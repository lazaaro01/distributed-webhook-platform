//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/messaging"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/postgres"
	amqp "github.com/rabbitmq/amqp091-go"
)

func fastPolicy(max int) domain.RetryPolicy {
	return domain.RetryPolicy{MaxAttempts: max, Initial: 20 * time.Millisecond, Max: 100 * time.Millisecond, Multiplier: 2}
}
func tenantKey(t *testing.T, f *fixture, org string) string {
	t.Helper()
	_, key, err := f.service.CreateKey(context.Background(), org, "inspection")
	if err != nil {
		t.Fatal(err)
	}
	return key
}
func pump(t *testing.T, store *postgres.Store, p *messaging.Publisher) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		for ctx.Err() == nil {
			op, stop := context.WithTimeout(ctx, 2*time.Second)
			sent, err := store.PublishOne(op, p.Publish)
			stop()
			if err != nil {
				done <- err
				return
			}
			if !sent {
				select {
				case <-ctx.Done():
					done <- ctx.Err()
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
		done <- ctx.Err()
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("publisher did not stop")
		}
	})
}
func getDelivery(t *testing.T, f *fixture, org, id string) domain.Delivery {
	t.Helper()
	d, err := f.service.Repo.Delivery(context.Background(), org, id)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
func due(t *testing.T, f *fixture, id string) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), `UPDATE deliveries SET next_attempt_at=now()-interval '1 second' WHERE id=$1;`, id); err != nil {
		t.Fatal(err)
	}
}
func replayRequest(f *fixture, key, id, idem string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/v1/deliveries/"+id+"/replay", nil)
	r.Header.Set("X-API-Key", key)
	if idem != "" {
		r.Header.Set("Idempotency-Key", idem)
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func TestRetryThenSuccessWithRealQueue(t *testing.T) {
	f := setup(t)
	url, top, pub := broker(t)
	org, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	key := tenantKey(t, f, org)
	var calls atomic.Int32
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(429)
		case 2:
			w.WriteHeader(503)
		default:
			w.WriteHeader(204)
		}
	})
	policy := fastPolicy(3)
	policy.Max = 2 * time.Second
	processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: policy}
	consume(t, url, top, processor, 2)
	pump(t, store, pub)
	eventually(t, func() bool { d := getDelivery(t, f, org, ids[0]); return d.Status == "retrying" && d.Attempts == 1 })
	first := getDelivery(t, f, org, ids[0])
	if first.NextAttemptAt.Sub(first.UpdatedAt) != time.Second {
		t.Fatal("Retry-After was not respected")
	}
	if _, claimed, err := store.Claim(context.Background(), ids[0], 30*time.Second, fastPolicy(1)); err != nil || claimed {
		t.Fatal("early duplicate acquired a claim", err)
	}
	if err := pub.Publish(context.Background(), domain.OutboxMessage{ID: "duplicate", DeliveryID: ids[0]}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return getDelivery(t, f, org, ids[0]).Status == "succeeded" })
	d := getDelivery(t, f, org, ids[0])
	if d.Attempts != 3 || calls.Load() != 3 || d.MaxAttempts == nil || *d.MaxAttempts != 3 {
		t.Fatalf("%+v calls=%d", d, calls.Load())
	}
	if count(t, f.pool, "outbox_messages") != 3 {
		t.Fatal("retry outbox count incorrect")
	}
	w := f.request("GET", "/v1/deliveries/"+ids[0]+"/attempts?limit=1", key, "")
	expect(t, w, 200)
	page := object(t, w)
	if page["next_cursor"].(string) == "" {
		t.Fatal("attempt cursor missing")
	}
	w = f.request("GET", "/v1/deliveries/"+ids[0]+"/attempts?limit=2&cursor="+page["next_cursor"].(string), key, "")
	expect(t, w, 200)
	if len(object(t, w)["items"].([]any)) != 2 {
		t.Fatal("attempt pagination incorrect")
	}
}

func TestDeadLetterNotificationAndConcurrentReplay(t *testing.T) {
	f := setup(t)
	url, top, pub := broker(t)
	org, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	key := tenantKey(t, f, org)
	var failing atomic.Bool
	failing.Store(true)
	var calls atomic.Int32
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if failing.Load() {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	})
	processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: fastPolicy(3)}
	consume(t, url, top, processor, 2)
	pump(t, store, pub)
	eventually(t, func() bool { return getDelivery(t, f, org, ids[0]).Status == "dead_letter" })
	original := getDelivery(t, f, org, ids[0])
	if original.Attempts != 3 || original.DeadLetterAt == nil || calls.Load() != 3 {
		t.Fatal("retry limit not respected", original)
	}
	eventually(t, func() bool { q, err := pub.Channel.QueueInspect(top.DeadQueue()); return err == nil && q.Messages == 1 })
	msg, ok, err := pub.Channel.Get(top.DeadQueue(), false)
	if err != nil || !ok {
		t.Fatal("DLQ missing", err)
	}
	var wire map[string]string
	if err = json.Unmarshal(msg.Body, &wire); err != nil {
		t.Fatal(err)
	}
	if wire["delivery_id"] != ids[0] || len(wire) != 1 || msg.DeliveryMode != amqp.Persistent || msg.Type != "webhook.delivery.dead_letter" {
		t.Fatal("invalid DLQ notification")
	}
	if err = msg.Ack(false); err != nil {
		t.Fatal(err)
	}
	failing.Store(false)
	var wg sync.WaitGroup
	responses := make(chan *httptest.ResponseRecorder, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); responses <- replayRequest(f, key, ids[0], "same-replay") }()
	}
	wg.Wait()
	close(responses)
	child := ""
	for w := range responses {
		expect(t, w, 202)
		got := object(t, w)["delivery_id"].(string)
		if child != "" && got != child {
			t.Fatal("concurrent replay duplicated execution")
		}
		child = got
	}
	eventually(t, func() bool { return getDelivery(t, f, org, child).Status == "succeeded" })
	old := getDelivery(t, f, org, ids[0])
	newDelivery := getDelivery(t, f, org, child)
	if old.Status != "dead_letter" || old.Attempts != 3 || !old.UpdatedAt.Equal(original.UpdatedAt) || newDelivery.Attempts != 1 || newDelivery.ReplayOf == nil || *newDelivery.ReplayOf != ids[0] || calls.Load() != 4 {
		t.Fatal("replay changed original or did not reset budget")
	}
	if count(t, f.pool, "delivery_replays") != 1 {
		t.Fatal("replay audit missing")
	}
	var requester, source, target string
	var at time.Time
	if err = f.pool.QueryRow(context.Background(), `SELECT organization_id::text,original_delivery_id::text,new_delivery_id::text,requested_at FROM delivery_replays`).Scan(&requester, &source, &target, &at); err != nil || requester != org || source != ids[0] || target != child || at.IsZero() {
		t.Fatal("invalid audit", err)
	}
	var notices int
	if err = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_messages WHERE kind='dead_letter'`).Scan(&notices); err != nil || notices != 1 {
		t.Fatal("duplicate logical DLQ notification", err)
	}
}

func TestRetrySnapshotSurvivesConfigurationChange(t *testing.T) {
	f := setup(t)
	org, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	first := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: fastPolicy(3)}
	if err := first.Process(context.Background(), ids[0]); err != nil {
		t.Fatal(err)
	}
	restarted := &application.Processor{Store: &postgres.Store{Pool: f.pool}, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: policyWithAttempts(1)}
	for i := 0; i < 2; i++ {
		due(t, f, ids[0])
		if err := restarted.Process(context.Background(), ids[0]); err != nil {
			t.Fatal(err)
		}
	}
	d := getDelivery(t, f, org, ids[0])
	if d.Status != "dead_letter" || d.Attempts != 3 || *d.MaxAttempts != 3 {
		t.Fatal("policy reset on restart", d)
	}
	if _, claimed, err := store.Claim(context.Background(), ids[0], 30*time.Second, policyWithAttempts(100)); err != nil || claimed {
		t.Fatal("exhausted delivery ran again", err)
	}
}

func TestReplayIsolationFiltersAndAtomicity(t *testing.T) {
	f := setup(t)
	org, ids := taskSeed(t, f, 2)
	key := tenantKey(t, f, org)
	_, other := f.organization(t, "Other")
	store := f.service.Repo.(*postgres.Store)
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(400) })
	processor := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: fastPolicy(3)}
	for _, id := range ids {
		if err := processor.Process(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"/v1/deliveries/" + ids[0], "/v1/deliveries/" + ids[0] + "/attempts"} {
		expect(t, f.request("GET", path, other, ""), 404)
	}
	expect(t, replayRequest(f, other, ids[0], "private"), 404)
	expect(t, f.request("GET", "/v1/deliveries?status=wrong", key, ""), 400)
	expect(t, f.request("GET", "/v1/deliveries?endpoint_id=invalid", key, ""), 400)
	w := f.request("GET", "/v1/deliveries?status=failed&event_type=payment.approved&limit=1", key, "")
	expect(t, w, 200)
	p := object(t, w)
	cursor := p["next_cursor"].(string)
	if cursor == "" {
		t.Fatal("delivery cursor missing")
	}
	w = f.request("GET", "/v1/deliveries?status=failed&event_type=payment.approved&limit=1&cursor="+cursor, key, "")
	expect(t, w, 200)
	if p["items"].([]any)[0].(map[string]any)["id"] == object(t, w)["items"].([]any)[0].(map[string]any)["id"] {
		t.Fatal("cursor duplicated delivery")
	}
	d := getDelivery(t, f, org, ids[0])
	for query, want := range map[string]int{"status=failed&endpoint_id=" + d.EndpointID: 1, "event_type=absent": 0, "from=2099-01-01T00:00:00Z": 0} {
		w := f.request("GET", "/v1/deliveries?"+query, key, "")
		expect(t, w, 200)
		if len(object(t, w)["items"].([]any)) != want {
			t.Fatal("filter incorrect", query)
		}
	}
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `CREATE FUNCTION reject_replay_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$; CREATE TRIGGER reject_replay_outbox BEFORE INSERT ON outbox_messages FOR EACH ROW EXECUTE FUNCTION reject_replay_outbox()`); err != nil {
		t.Fatal(err)
	}
	expect(t, replayRequest(f, key, ids[0], "atomic"), 503)
	if count(t, f.pool, "deliveries") != 2 || count(t, f.pool, "outbox_messages") != 2 || count(t, f.pool, "delivery_replays") != 0 {
		t.Fatal("partial replay committed")
	}
	if _, err := f.pool.Exec(ctx, `DROP TRIGGER reject_replay_outbox ON outbox_messages`); err != nil {
		t.Fatal(err)
	}
	expect(t, f.request("PATCH", "/v1/endpoints/"+d.EndpointID, key, `{"enabled":false}`), 200)
	expect(t, replayRequest(f, key, ids[0], "atomic"), 409)
	expect(t, f.request("PATCH", "/v1/endpoints/"+d.EndpointID, key, `{"enabled":true}`), 200)
	w = replayRequest(f, key, ids[0], "atomic")
	expect(t, w, 202)
	child := object(t, w)["delivery_id"].(string)
	expect(t, replayRequest(f, key, child, "pending"), 409)
	for i := 0; i < 2; i++ {
		expect(t, replayRequest(f, key, ids[0], ""), 202)
	}
	if count(t, f.pool, "delivery_replays") != 3 {
		t.Fatal("explicit replay without key not audited")
	}
	expect(t, replayRequest(f, key, ids[0], strings.Repeat("k", 201)), 400)
	if getDelivery(t, f, org, ids[0]).Status != "failed" {
		t.Fatal("original changed")
	}
}

func TestRetryResultRollbackDoesNotAcknowledgeWork(t *testing.T) {
	f := setup(t)
	_, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	ctx := context.Background()
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	p := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: fastPolicy(2)}
	if _, err := f.pool.Exec(ctx, `CREATE FUNCTION reject_retry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$; CREATE TRIGGER reject_retry BEFORE INSERT ON outbox_messages FOR EACH ROW EXECUTE FUNCTION reject_retry()`); err != nil {
		t.Fatal(err)
	}
	if err := p.Process(ctx, ids[0]); err == nil {
		t.Fatal("retry persistence failure swallowed")
	}
	var status, reason string
	var response *int
	if err := f.pool.QueryRow(ctx, `SELECT status,last_response_status FROM deliveries`).Scan(&status, &response); err != nil || status != "processing" || response != nil {
		t.Fatal("partial retry result committed", err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT error_message FROM delivery_attempts`).Scan(&reason); err != nil || reason != "processing" {
		t.Fatal("partial attempt result committed", err)
	}
	if count(t, f.pool, "outbox_messages") != 1 {
		t.Fatal("partial retry outbox")
	}
}

func TestDueScheduleControlsPublisher(t *testing.T) {
	f := setup(t)
	org, ids := taskSeed(t, f, 1)
	store := f.service.Repo.(*postgres.Store)
	ctx := context.Background()
	// Mark only the initial notification published; then fail an actual HTTP attempt.
	if _, err := store.PublishOne(ctx, func(context.Context, domain.OutboxMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	sender := receiver(t, f, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	p := &application.Processor{Store: store, Sender: sender, Vault: f.service.Vault, Lease: 30 * time.Second, Policy: policyWithAttempts(8)}
	if err := p.Process(ctx, ids[0]); err != nil {
		t.Fatal(err)
	}
	called := false
	sent, err := store.PublishOne(ctx, func(context.Context, domain.OutboxMessage) error { called = true; return nil })
	if err != nil || sent || called {
		t.Fatal("retry published before due")
	}
	d := getDelivery(t, f, org, ids[0])
	if d.Status != "retrying" || d.Attempts != 1 {
		t.Fatal(fmt.Sprintf("%+v", d))
	}
	var same bool
	if err = f.pool.QueryRow(ctx, `SELECT o.available_at=d.next_attempt_at FROM outbox_messages o JOIN deliveries d ON d.id=o.delivery_id WHERE o.published_at IS NULL`).Scan(&same); err != nil || !same {
		t.Fatal("schedule is not atomic", err)
	}
}
