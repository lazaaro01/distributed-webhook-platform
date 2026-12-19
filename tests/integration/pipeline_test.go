//go:build integration

package integration

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/httpclient"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/messaging"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/postgres"
	"github.com/local/distributed-webhook-platform/internal/security"
)

func broker(t *testing.T) (string, messaging.Topology, *messaging.Publisher) {
	t.Helper()
	url := os.Getenv("TEST_RABBITMQ_URL")
	if url == "" {
		t.Fatal("TEST_RABBITMQ_URL required; real broker tests never skip")
	}
	suffix, err := security.Token()
	if err != nil {
		t.Fatal(err)
	}
	name := "test." + suffix
	topology := messaging.Topology{Exchange: name, Queue: name, RoutingKey: "delivery"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p, err := messaging.NewPublisher(ctx, url, topology, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := messaging.Dial(ctx, url, 3*time.Second)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		ch, err := conn.Channel()
		if err != nil {
			t.Error(err)
			return
		}
		if _, err = ch.QueueDelete(name, false, false, false); err != nil {
			t.Error(err)
		}
		if _, err = ch.QueueDelete(topology.DeadQueue(), false, false, false); err != nil {
			t.Error(err)
		}
		if err = ch.ExchangeDelete(name, false, false); err != nil {
			t.Error(err)
		}
	})
	return url, topology, p
}
func eventually(t *testing.T, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("condition not reached")
		case <-time.After(20 * time.Millisecond):
		}
	}
}
func taskSeed(t *testing.T, f *fixture, n int) (string, []string) {
	t.Helper()
	org, key := f.organization(t, "Pipeline")
	for i := 0; i < n; i++ {
		id := f.endpoint(t, key)
		expect(t, f.request("PATCH", "/v1/endpoints/"+id, key, `{"url":"http://receiver.example/receive"}`), 200)
		expect(t, f.request("PUT", "/v1/endpoints/"+id+"/subscriptions", key, `{"event_types":["payment.approved"]}`), 200)
	}
	expect(t, f.request("POST", "/v1/events", key, `{"event_type":"payment.approved","idempotency_key":"pipeline","payload":{ "amount": 150.0 }}`), 202)
	rows, err := f.pool.Query(context.Background(), `SELECT id::text FROM deliveries ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return org, ids
}
func receiver(t *testing.T, f *fixture, handle http.HandlerFunc) *httpclient.Sender {
	t.Helper()
	server := httptest.NewServer(handle)
	t.Cleanup(server.Close)
	// The only test seam maps a validated public IP to a loopback test listener.
	// HTTP/TCP, HMAC, PostgreSQL and AMQP remain real. Production has no such mapping.
	return httpclient.NewWithDialer(security.URLValidator{Resolver: publicDNS{}}, 2*time.Second, 256, func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	})
}
func consume(t *testing.T, url string, top messaging.Topology, p *application.Processor, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var ready atomic.Bool
	consumer := &messaging.Consumer{URL: url, Topology: top, Concurrency: n, Timeout: 3 * time.Second, Ready: &ready}
	go func() { done <- consumer.RunSession(ctx, p) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("consumer goroutines did not stop")
		}
	})
	eventually(t, ready.Load)
}

func TestRoutedConfirmsDuplicatesAndWorkers(t *testing.T) {
	f := setup(t)
	url, top, publisher := broker(t)
	_, ids := taskSeed(t, f, 3)
	store := f.service.Repo.(*postgres.Store)
	var calls, active, maximum atomic.Int32
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		n := active.Add(1)
		defer active.Add(-1)
		for old := maximum.Load(); n > old; old = maximum.Load() {
			if maximum.CompareAndSwap(old, n) {
				break
			}
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != `{ "amount": 150.0 }` {
			t.Error("payload bytes changed")
		}
		var secret []byte
		var org string
		err := f.pool.QueryRow(r.Context(), `SELECT e.secret_encrypted,e.organization_id::text FROM endpoints e JOIN deliveries d ON e.id=d.endpoint_id WHERE d.id=$1`, r.Header.Get("X-Webhook-Delivery")).Scan(&secret, &org)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		plain, err := f.service.Vault.Decrypt(secret, org)
		if err != nil {
			t.Error(err)
		}
		mac := hmac.New(sha256.New, []byte(plain))
		mac.Write([]byte(r.Header.Get("X-Webhook-Timestamp") + "."))
		mac.Write(body)
		if r.Header.Get("X-Webhook-Signature") != hex.EncodeToString(mac.Sum(nil)) || r.Header.Get("X-Webhook-ID") == "" {
			t.Error("signature or headers invalid")
		}
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(204)
	})
	processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: domain.DefaultRetryPolicy()}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	publisher.Topology.RoutingKey = "unbound"
	if _, err := store.PublishOne(ctx, publisher.Publish); err == nil {
		t.Fatal("unroutable publication marked successful")
	}
	var published int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE published_at IS NOT NULL`).Scan(&published); err != nil || published != 0 {
		t.Fatal("unroutable outbox committed", err)
	}
	publisher.Topology.RoutingKey = top.RoutingKey
	// Simulate crash after broker confirmation but before DB commit. The next publish duplicates it.
	if _, err := store.PublishOne(ctx, func(ctx context.Context, m domain.OutboxMessage) error {
		if err := publisher.Publish(ctx, m); err != nil {
			return err
		}
		return errors.New("injected post-confirm crash")
	}); err == nil {
		t.Fatal("injected failure ignored")
	}
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE published_at IS NOT NULL`).Scan(&published); err != nil || published != 0 {
		t.Fatal("post-confirm crash committed outbox", err)
	}
	for {
		sent, err := store.PublishOne(ctx, publisher.Publish)
		if err != nil {
			t.Fatal(err)
		}
		if !sent {
			break
		}
	}
	consume(t, url, top, processor, 1)
	consume(t, url, top, processor, 1)
	eventually(t, func() bool {
		var n int
		err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM deliveries WHERE status='succeeded'`).Scan(&n)
		return err == nil && n == len(ids)
	})
	if calls.Load() != 3 || count(t, f.pool, "delivery_attempts") != 3 {
		t.Fatalf("duplicate HTTP attempts: calls=%d", calls.Load())
	}
	if maximum.Load() > 2 {
		t.Fatal("configured concurrency exceeded")
	}
	var excerpts int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM delivery_attempts WHERE response_body_excerpt IS NOT NULL`).Scan(&excerpts); err != nil || excerpts != 0 {
		t.Fatal("destination body stored", err)
	}
}

func TestClaimsRecoveryAndFencing(t *testing.T) {
	f := setup(t)
	_, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	ctx := context.Background()
	var wg sync.WaitGroup
	var won atomic.Int32
	tasks := make(chan domain.DeliveryTask, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task, ok, err := store.Claim(ctx, ids[0], 30*time.Second, policyWithAttempts(2))
			if err != nil {
				t.Error(err)
			}
			if ok {
				won.Add(1)
				tasks <- task
			}
		}()
	}
	wg.Wait()
	close(tasks)
	if won.Load() != 1 {
		t.Fatal("claim was not atomic")
	}
	old := <-tasks
	if _, err := f.pool.Exec(ctx, `UPDATE deliveries SET lease_until=now()-interval '1 second' WHERE id=$1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := store.Recover(ctx, policyWithAttempts(2)); err != nil {
		t.Fatal(err)
	}
	if err := store.Recover(ctx, policyWithAttempts(2)); err != nil {
		t.Fatal(err)
	}
	if count(t, f.pool, "outbox_messages") != 2 {
		t.Fatal("recovery was not idempotent")
	}
	if _, err := f.pool.Exec(ctx, `UPDATE deliveries SET next_attempt_at=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	next, ok, err := store.Claim(ctx, ids[0], 30*time.Second, policyWithAttempts(2))
	if err != nil || !ok || next.Attempt != 2 {
		t.Fatal("recovery failed", err)
	}
	if err := store.Finish(ctx, old, domain.DeliveryOutcome{Status: "succeeded", Result: domain.DeliveryResult{Status: 200}}); err == nil {
		t.Fatal("stale token overwrote new claim")
	}
	if _, err := f.pool.Exec(ctx, `UPDATE deliveries SET lease_until=now()-interval '1 second' WHERE id=$1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := store.Recover(ctx, policyWithAttempts(2)); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := f.pool.QueryRow(ctx, `SELECT status FROM deliveries WHERE id=$1`, ids[0]).Scan(&status); err != nil || status != "dead_letter" {
		t.Fatal("claim limit not respected", status, err)
	}
	var interrupted int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM delivery_attempts WHERE error_message='interrupted_unknown_outcome'`).Scan(&interrupted); err != nil || interrupted != 2 {
		t.Fatal("interrupted history lost", err)
	}
}

func TestHTTPFailuresAndDisabledEndpointPersist(t *testing.T) {
	for _, mode := range []string{"503", "disabled", "private"} {
		t.Run(mode, func(t *testing.T) {
			f := setup(t)
			_, ids := taskSeed(t, f, 1)
			store := f.service.Repo.(*postgres.Store)
			ctx := context.Background()
			var calls atomic.Int32
			sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(503)
				w.Write([]byte("sensitive response"))
			})
			if mode == "disabled" {
				if _, err := f.pool.Exec(ctx, `UPDATE endpoints SET enabled=false`); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "private" {
				if _, err := f.pool.Exec(ctx, `UPDATE endpoints SET url='http://169.254.169.254/latest'`); err != nil {
					t.Fatal(err)
				}
			}
			processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: domain.DefaultRetryPolicy()}
			for i := 0; i < 2; i++ {
				if err := processor.Process(ctx, ids[0]); err != nil {
					t.Fatal(err)
				}
			}
			var status, reason string
			var attempts int
			if err := f.pool.QueryRow(ctx, `SELECT status,attempts,last_error FROM deliveries`).Scan(&status, &attempts, &reason); err != nil {
				t.Fatal(err)
			}
			want := int32(0)
			if mode == "503" {
				want = 1
			}
			wantedStatus := "failed"
			if mode == "503" {
				wantedStatus = "retrying"
			}
			if status != wantedStatus || attempts != 1 || calls.Load() != want || strings.Contains(reason, "sensitive") {
				t.Fatal("failure state incorrect", status, attempts, reason)
			}
			if count(t, f.pool, "delivery_attempts") != 1 {
				t.Fatal("terminal duplicate executed")
			}
		})
	}
}

func TestConsumerCancellationLeavesRecoverableTask(t *testing.T) {
	f := setup(t)
	url, top, pub := broker(t)
	_, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	started := make(chan struct{})
	var once sync.Once
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		once.Do(func() { close(started) })
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	})
	processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: domain.DefaultRetryPolicy()}
	ctx, cancel := context.WithCancel(context.Background())
	var ready atomic.Bool
	consumer := &messaging.Consumer{URL: url, Topology: top, Concurrency: 1, Timeout: 3 * time.Second, Ready: &ready}
	done := make(chan error, 1)
	go func() { done <- consumer.RunSession(ctx, processor) }()
	defer cancel()
	op, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if _, err := store.PublishOne(op, pub.Publish); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("delivery not started")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not stop")
	}
	var status string
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM deliveries WHERE id=$1`, ids[0]).Scan(&status); err != nil || status != "processing" {
		t.Fatal("canceled task lost", status, err)
	}
	if _, err := f.pool.Exec(context.Background(), `UPDATE deliveries SET lease_until=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if err := store.Recover(context.Background(), domain.DefaultRetryPolicy()); err != nil {
		t.Fatal(err)
	}
	var reason string
	if err := f.pool.QueryRow(context.Background(), `SELECT status,last_error FROM deliveries`).Scan(&status, &reason); err != nil || status != "retrying" || reason != "interrupted_unknown_outcome" {
		t.Fatal(fmt.Sprint(status, reason, err))
	}
	if _, err := f.pool.Exec(context.Background(), `UPDATE deliveries SET next_attempt_at=now(); UPDATE outbox_messages SET available_at=now()`); err != nil {
		t.Fatal(err)
	}
	var completed atomic.Int32
	restoredSender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) { completed.Add(1); w.WriteHeader(204) })
	restored := &application.Processor{Store: store, Sender: restoredSender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: domain.DefaultRetryPolicy()}
	consume(t, url, top, restored, 1)
	resume, stopResume := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopResume()
	for {
		sent, err := store.PublishOne(resume, pub.Publish)
		if err != nil {
			t.Fatal(err)
		}
		if !sent {
			break
		}
	}
	eventually(t, func() bool {
		var status string
		return f.pool.QueryRow(context.Background(), `SELECT status FROM deliveries WHERE id=$1`, ids[0]).Scan(&status) == nil && status == "succeeded"
	})
	if completed.Load() != 1 || count(t, f.pool, "delivery_attempts") != 2 {
		t.Fatal("recovered task did not finish exactly one new attempt")
	}
}

func policyWithAttempts(max int) domain.RetryPolicy {
	p := domain.DefaultRetryPolicy()
	p.MaxAttempts = max
	return p
}
