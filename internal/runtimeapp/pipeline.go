// Package runtimeapp composes independent background processes and their lifecycle.
package runtimeapp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/config"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/httpclient"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/messaging"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/postgres"
	"github.com/local/distributed-webhook-platform/internal/security"
	"github.com/local/distributed-webhook-platform/migrations"
	amqp "github.com/rabbitmq/amqp091-go"
)

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
func Main(role string) {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := Run(role, log); err != nil {
		log.Error("process stopped", "role", role, "reason", err.Error())
		os.Exit(1)
	}
}
func Run(role string, log *slog.Logger) error {
	c, err := config.LoadPipeline(role)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pc, err := pgxpool.ParseConfig(c.Base.DatabaseURL)
	if err != nil {
		return errors.New("invalid database config")
	}
	pc.MaxConns = int32(c.Concurrency + 4)
	pc.ConnConfig.ConnectTimeout = 3 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return errors.New("database pool failed")
	}
	defer pool.Close()
	store := &postgres.Store{Pool: pool}
	topology := messaging.Topology{Exchange: c.Exchange, Queue: c.Queue, RoutingKey: c.RoutingKey}
	var ready atomic.Bool
	var processor *application.Processor
	if role == "worker" {
		vault, err := security.NewVault(c.Base.EncryptionKey)
		if err != nil {
			return err
		}
		sender := httpclient.New(security.URLValidator{Production: c.Base.Environment == "production"}, c.HTTPTimeout, c.ResponseLimit)
		defer sender.Client.CloseIdleConnections()
		processor = &application.Processor{Store: store, Sender: sender, Vault: vault, Lease: c.Lease, Policy: c.Retry}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"live"}`))
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		w.Header().Set("Content-Type", "application/json")
		var version bool
		err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, migrations.Current).Scan(&version)
		if !ready.Load() || err != nil || !version {
			w.WriteHeader(503)
			w.Write([]byte(`{"error":{"code":"not_ready","message":"essential dependency unavailable"}}`))
			return
		}
		w.Write([]byte(`{"status":"ready"}`))
	})
	server := &http.Server{Addr: c.Base.Addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.ListenAndServe() }()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			var err error
			if role == "worker" {
				consumer := &messaging.Consumer{URL: c.Base.RabbitURL, Topology: topology, Concurrency: c.Concurrency, Timeout: c.PublishTimeout, Ready: &ready}
				err = consumer.RunSession(ctx, processor)
			} else {
				err = publisherSession(ctx, c, store, topology, &ready)
			}
			ready.Store(false)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				log.Warn("session unavailable; reconnecting", "role", role)
			}
			if !sleep(ctx, time.Second) {
				return
			}
		}
	}()
	if role == "worker" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				op, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := store.Recover(op, c.Retry)
				cancel()
				if err != nil && ctx.Err() == nil {
					log.Warn("recovery unavailable")
				}
				if !sleep(ctx, time.Second) {
					return
				}
			}
		}()
	}
	log.Info("process started", "role", role, "address", c.Base.Addr)
	var runErr error
	select {
	case <-ctx.Done():
	case err := <-serverDone:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	}
	cancel()
	ready.Store(false)
	wg.Wait()
	shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	if err := server.Shutdown(shutdown); err != nil {
		server.Close()
		if runErr == nil {
			runErr = err
		}
	}
	return runErr
}
func publisherSession(ctx context.Context, c config.Pipeline, store *postgres.Store, t messaging.Topology, ready *atomic.Bool) error {
	p, err := messaging.NewPublisher(ctx, c.Base.RabbitURL, t, c.PublishTimeout)
	if err != nil {
		return err
	}
	defer p.Close()
	stop := context.AfterFunc(ctx, p.Close)
	defer stop()
	ready.Store(true)
	defer ready.Store(false)
	closed := p.Conn.NotifyClose(make(chan *amqp.Error, 1))
	channelClosed := p.Channel.NotifyClose(make(chan *amqp.Error, 1))
	for ctx.Err() == nil {
		if p.Conn.IsClosed() || p.Channel.IsClosed() {
			return errors.New("publisher connection closed")
		}
		op, cancel := context.WithTimeout(ctx, c.PublishTimeout)
		sent, err := store.PublishOne(op, p.Publish)
		cancel()
		if err != nil {
			return err
		}
		if !sent {
			timer := time.NewTimer(c.Poll)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-closed:
				timer.Stop()
				return errors.New("publisher connection closed")
			case <-channelClosed:
				timer.Stop()
				return errors.New("publisher channel closed")
			case <-timer.C:
			}
		}
	}
	return ctx.Err()
}
