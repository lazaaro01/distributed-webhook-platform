package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/config"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/postgres"
	"github.com/local/distributed-webhook-platform/internal/interfaces/httpapi"
	"github.com/local/distributed-webhook-platform/internal/security"
	"github.com/local/distributed-webhook-platform/migrations"
	amqp "github.com/rabbitmq/amqp091-go"
)

func run(log *slog.Logger) error {
	c, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pc, err := pgxpool.ParseConfig(c.DatabaseURL)
	if err != nil {
		return errors.New("invalid database config")
	}
	pc.MaxConns = 20
	pc.ConnConfig.ConnectTimeout = 3 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return errors.New("database pool failed")
	}
	defer pool.Close()
	vault, err := security.NewVault(c.EncryptionKey)
	if err != nil {
		return err
	}
	service := &application.Service{Repo: &postgres.Store{Pool: pool}, Vault: vault, URLs: security.URLValidator{Production: c.Environment == "production"}}
	api := &httpapi.API{Service: service, AdminToken: c.AdminToken, Logger: log, Ready: func(ctx context.Context) error {
		if err := pool.Ping(ctx); err != nil {
			return err
		}
		var schema bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, migrations.Current).Scan(&schema); err != nil {
			return err
		}
		if !schema {
			return errors.New("migrations pending")
		}
		// Readiness performs a real protocol/authentication handshake, not only a TCP probe.
		conn, err := amqp.DialConfig(c.RabbitURL, amqp.Config{Dial: func(network, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: 2 * time.Second}
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			deadline := time.Now().Add(2 * time.Second)
			if t, ok := ctx.Deadline(); ok && t.Before(deadline) {
				deadline = t
			}
			if err := conn.SetDeadline(deadline); err != nil {
				conn.Close()
				return nil, err
			}
			return conn, nil
		}})
		if err != nil {
			return err
		}
		return conn.Close()
	}}
	srv := &http.Server{Addr: c.Addr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	log.Info("API started", "address", c.Addr, "environment", c.Environment)
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close()
		return err
	}
	err = <-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("API stopped", "reason", err.Error())
		os.Exit(1)
	}
}
