//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/infrastructure/postgres"
	"github.com/local/distributed-webhook-platform/internal/interfaces/httpapi"
	"github.com/local/distributed-webhook-platform/internal/security"
	"github.com/local/distributed-webhook-platform/migrations"
)

const adminToken = "integration-test-admin-token-32-bytes"

type publicDNS struct{}

func (publicDNS) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
}

type fixture struct {
	pool    *pgxpool.Pool
	service *application.Service
	handler http.Handler
}

func setup(t *testing.T) *fixture {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("TEST_DATABASE_URL required; integration tests never silently skip")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	suffix := make([]byte, 8)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatal(err)
	}
	schema := "test_" + hex.EncodeToString(suffix)
	if _, err := root.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := root.Exec(ctx, `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := migrations.Up(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(ctx, pool); err != nil {
		t.Fatal("migration second run:", err)
	}
	vault, err := security.NewVault(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	svc := &application.Service{Repo: &postgres.Store{Pool: pool}, Vault: vault, URLs: security.URLValidator{Resolver: publicDNS{}}}
	api := &httpapi.API{Service: svc, AdminToken: adminToken, Ready: pool.Ping}
	return &fixture{pool, svc, api.Handler()}
}
func (f *fixture) request(method, path, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-API-Key", key)
	r.Header.Set("Authorization", "Bearer "+adminToken)
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}
func expect(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("HTTP %d, want %d: %s", w.Code, status, w.Body)
	}
}
func object(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	return v
}
func (f *fixture) organization(t *testing.T, name string) (string, string) {
	t.Helper()
	w := f.request("POST", "/v1/organizations", "", `{"name":"`+name+`"}`)
	expect(t, w, 201)
	v := object(t, w)
	return v["organization"].(map[string]any)["id"].(string), v["key"].(string)
}
func (f *fixture) endpoint(t *testing.T, key string) string {
	t.Helper()
	w := f.request("POST", "/v1/endpoints", key, `{"url":"https://webhook.example/receive","description":"payments"}`)
	expect(t, w, 201)
	v := object(t, w)
	if len(v["secret"].(string)) != 43 {
		t.Fatal("missing shared secret")
	}
	return v["endpoint"].(map[string]any)["id"].(string)
}
func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestOrganizationKeysEndpoints(t *testing.T) {
	f := setup(t)
	org, key := f.organization(t, "Acme")
	_, other := f.organization(t, "Other")
	expect(t, f.request("GET", "/v1/organizations/me", key, ""), 200)
	expect(t, f.request("GET", "/v1/organizations/me", "invalid", ""), 401)
	r := httptest.NewRequest("POST", "/v1/organizations", strings.NewReader(`{"name":"bad"}`))
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	expect(t, w, 401)
	endpoint := f.endpoint(t, key)
	for _, method := range []string{"GET", "PATCH", "DELETE"} {
		body := ""
		if method == "PATCH" {
			body = `{"enabled":false}`
		}
		expect(t, f.request(method, "/v1/endpoints/"+endpoint, other, body), 404)
	}
	expect(t, f.request("PUT", "/v1/endpoints/"+endpoint+"/subscriptions", other, `{"event_types":["payment.approved"]}`), 404)
	expect(t, f.request("PUT", "/v1/endpoints/"+endpoint+"/subscriptions", key, `{"event_types":["payment.approved","payment.approved"]}`), 400)
	expect(t, f.request("PUT", "/v1/endpoints/"+endpoint+"/subscriptions", key, `{"event_types":["payment.approved"]}`), 200)
	expect(t, f.request("GET", "/v1/endpoints/"+endpoint+"/subscriptions", key, ""), 200)
	expect(t, f.request("PATCH", "/v1/endpoints/"+endpoint, key, `{"enabled":false,"description":"paused"}`), 200)
	expect(t, f.request("PATCH", "/v1/endpoints/"+endpoint, key, `{"url":"http://127.0.0.1/admin"}`), 400)
	expect(t, f.request("GET", "/v1/endpoints?limit=1", key, ""), 200)
	var encrypted []byte
	if err := f.pool.QueryRow(context.Background(), `SELECT secret_encrypted FROM endpoints WHERE id=$1`, endpoint).Scan(&encrypted); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.Vault.Decrypt(encrypted, org); err != nil {
		t.Fatal(err)
	}
	w = f.request("POST", "/v1/api-keys", key, `{"name":"secondary"}`)
	expect(t, w, 201)
	v := object(t, w)
	second := v["key"].(string)
	keyID := v["api_key"].(map[string]any)["id"].(string)
	expect(t, f.request("DELETE", "/v1/api-keys/"+keyID, other, ""), 404)
	expect(t, f.request("GET", "/v1/organizations/me", second, ""), 200)
	list := f.request("GET", "/v1/api-keys", key, "")
	expect(t, list, 200)
	if strings.Contains(list.Body.String(), second) {
		t.Fatal("plaintext key leaked")
	}
	expect(t, f.request("DELETE", "/v1/api-keys/"+keyID, key, ""), 204)
	expect(t, f.request("GET", "/v1/organizations/me", second, ""), 401)
	expect(t, f.request("DELETE", "/v1/endpoints/"+endpoint, key, ""), 204)
	expect(t, f.request("GET", "/v1/endpoints/"+endpoint, key, ""), 404)
	expect(t, f.request("GET", "/v1/events/not-a-uuid", key, ""), 400)
}

func TestConcurrentIdempotencyFanoutAndPagination(t *testing.T) {
	f := setup(t)
	_, key := f.organization(t, "Acme")
	_, other := f.organization(t, "Other")
	for i := 0; i < 2; i++ {
		id := f.endpoint(t, key)
		expect(t, f.request("PUT", "/v1/endpoints/"+id+"/subscriptions", key, `{"event_types":["payment.approved"]}`), 200)
	}
	_ = f.endpoint(t, other)
	const body = `{"event_type":"payment.approved","idempotency_key":"same-key","payload":{"amount":150,"currency":"BRL"}}`
	var wg sync.WaitGroup
	results := make(chan *httptest.ResponseRecorder, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); results <- f.request("POST", "/v1/events", key, body) }()
	}
	wg.Wait()
	close(results)
	eventID := ""
	for w := range results {
		expect(t, w, 202)
		id := object(t, w)["event_id"].(string)
		if eventID != "" && eventID != id {
			t.Fatal("duplicate event created")
		}
		eventID = id
	}
	for table, want := range map[string]int{"events": 1, "deliveries": 2, "outbox_messages": 2} {
		if n := count(t, f.pool, table); n != want {
			t.Fatalf("%s=%d want %d", table, n, want)
		}
	}
	expect(t, f.request("POST", "/v1/events", key, `{"event_type":"payment.approved","idempotency_key":"same-key","payload":{"currency":"BRL", "amount":150.0}}`), 202)
	expect(t, f.request("POST", "/v1/events", key, strings.Replace(body, "150", "151", 1)), 409)
	expect(t, f.request("GET", "/v1/events/"+eventID, other, ""), 404)
	expect(t, f.request("GET", "/v1/events/"+eventID, key, ""), 200)
	for i := 0; i < 3; i++ {
		expect(t, f.request("POST", "/v1/events", key, fmt.Sprintf(`{"event_type":"other","idempotency_key":"key-%d","payload":{"ok":true}}`, i)), 202)
	}
	w := f.request("GET", "/v1/events?limit=2", key, "")
	expect(t, w, 200)
	v := object(t, w)
	cursor := v["next_cursor"].(string)
	if cursor == "" {
		t.Fatal("missing cursor")
	}
	first := v["items"].([]any)
	w = f.request("GET", "/v1/events?limit=2&cursor="+cursor, key, "")
	expect(t, w, 200)
	v = object(t, w)
	if len(v["items"].([]any)) != 2 {
		t.Fatal("incomplete page")
	}
	seen := map[string]bool{}
	for _, item := range append(first, v["items"].([]any)...) {
		id := item.(map[string]any)["id"].(string)
		if seen[id] {
			t.Fatal("duplicate cursor result")
		}
		seen[id] = true
	}
	w = f.request("GET", "/v1/events?event_type=payment.approved", key, "")
	expect(t, w, 200)
	if len(object(t, w)["items"].([]any)) != 1 {
		t.Fatal("event_type filter")
	}
	expect(t, f.request("POST", "/v1/events", other, body), 202)
}

func TestIngestionRollbackAndDisabledEndpoints(t *testing.T) {
	f := setup(t)
	org, key := f.organization(t, "Acme")
	endpoint := f.endpoint(t, key)
	expect(t, f.request("PUT", "/v1/endpoints/"+endpoint+"/subscriptions", key, `{"event_types":["payment.approved"]}`), 200)
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `CREATE FUNCTION reject_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected outbox failure'; END $$; CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox_messages FOR EACH ROW EXECUTE FUNCTION reject_outbox()`); err != nil {
		t.Fatal(err)
	}
	e := domain.Event{EventType: "payment.approved", IdempotencyKey: "atomic", Payload: []byte(`{"ok":true}`)}
	if _, err := f.service.Ingest(ctx, org, e); err == nil {
		t.Fatal("outbox failure ignored")
	}
	for _, table := range []string{"events", "deliveries", "outbox_messages"} {
		if count(t, f.pool, table) != 0 {
			t.Fatalf("partial commit: %s", table)
		}
	}
	if _, err := f.pool.Exec(ctx, `DROP TRIGGER reject_outbox ON outbox_messages`); err != nil {
		t.Fatal(err)
	}
	expect(t, f.request("PATCH", "/v1/endpoints/"+endpoint, key, `{"enabled":false}`), 200)
	if _, err := f.service.Ingest(ctx, org, e); err != nil {
		t.Fatal(err)
	}
	if count(t, f.pool, "events") != 1 || count(t, f.pool, "deliveries") != 0 {
		t.Fatal("disabled fanout")
	}
	// The database independently rejects cross-organization references.
	otherOrg, _ := f.organization(t, "Other")
	var eventID string
	if err := f.pool.QueryRow(ctx, `SELECT id::text FROM events`).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO deliveries(organization_id,event_id,endpoint_id) VALUES($1,$2,$3)`, otherOrg, eventID, endpoint); err == nil {
		t.Fatal("cross tenant FK accepted")
	}
}

func TestInputLimitsAndSecretStorage(t *testing.T) {
	f := setup(t)
	_, key := f.organization(t, "Acme")
	expect(t, f.request("POST", "/v1/events", key, `{"event_type":"test","idempotency_key":"big","payload":"`+strings.Repeat("x", 65536)+`"}`), 400)
	expect(t, f.request("POST", "/v1/events", key, `{"event_type":"test","idempotency_key":"big","payload":"`+strings.Repeat("x", 80*1024)+`"}`), 413)
	expect(t, f.request("POST", "/v1/endpoints", key, `{"url":"https://169.254.169.254/latest"}`), 400)
	expect(t, f.request("POST", "/v1/events", key, `{"event_type":"test","idempotency_key":"nul","payload":{"v":"\u0000"}}`), 400)
	for _, payload := range []string{`"\ud800"`, `1e999999`} {
		expect(t, f.request("POST", "/v1/events", key, `{"event_type":"test","idempotency_key":"invalid-jsonb","payload":`+payload+`}`), 400)
	}
	var hash []byte
	var used *time.Time
	if err := f.pool.QueryRow(context.Background(), `SELECT key_hash,last_used_at FROM api_keys`).Scan(&hash, &used); err != nil {
		t.Fatal(err)
	}
	if len(hash) != 32 || string(hash) == key || used == nil {
		t.Fatal("credential storage or usage tracking")
	}
}
