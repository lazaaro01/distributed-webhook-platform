package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/local/distributed-webhook-platform/internal/application"
	"github.com/local/distributed-webhook-platform/internal/domain"
)

type API struct {
	Service    *application.Service
	AdminToken string
	Ready      func(context.Context) error
	Logger     *slog.Logger
}
type orgKey struct{}

// muxWriter keeps ServeMux's unknown route/method responses in the API error format.
type muxWriter struct {
	http.ResponseWriter
	replaced bool
}

func (w *muxWriter) WriteHeader(status int) {
	if (status == 404 || status == 405) && !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
		w.Header().Set("Content-Type", "application/json")
		code, message := "not_found", "route not found"
		if status == 405 {
			code, message = "method_not_allowed", "method not allowed"
		}
		writeError(w.ResponseWriter, status, code, message)
		w.replaced = true
		return
	}
	w.ResponseWriter.WriteHeader(status)
}
func (w *muxWriter) Write(p []byte) (int, error) {
	if w.replaced {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func org(r *http.Request) string { return r.Context().Value(orgKey{}).(string) }
func (a *API) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { write(w, 200, map[string]string{"status": "live"}) })
	m.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := a.Ready(ctx); err != nil {
			writeError(w, 503, "not_ready", "essential dependency unavailable")
			return
		}
		write(w, 200, map[string]string{"status": "ready"})
	})
	m.HandleFunc("POST /v1/organizations", a.createOrganization)
	private := http.NewServeMux()
	private.HandleFunc("GET /v1/organizations/me", a.organization)
	private.HandleFunc("POST /v1/api-keys", a.createKey)
	private.HandleFunc("GET /v1/api-keys", a.keys)
	private.HandleFunc("DELETE /v1/api-keys/{id}", a.revokeKey)
	private.HandleFunc("POST /v1/endpoints", a.createEndpoint)
	private.HandleFunc("GET /v1/endpoints", a.endpoints)
	private.HandleFunc("GET /v1/endpoints/{id}", a.endpoint)
	private.HandleFunc("PATCH /v1/endpoints/{id}", a.patchEndpoint)
	private.HandleFunc("DELETE /v1/endpoints/{id}", a.deleteEndpoint)
	private.HandleFunc("PUT /v1/endpoints/{id}/subscriptions", a.setSubscriptions)
	private.HandleFunc("GET /v1/endpoints/{id}/subscriptions", a.subscriptions)
	private.HandleFunc("POST /v1/events", a.ingest)
	private.HandleFunc("GET /v1/events", a.events)
	private.HandleFunc("GET /v1/events/{id}", a.event)
	private.HandleFunc("GET /v1/deliveries", a.deliveries)
	private.HandleFunc("GET /v1/deliveries/{id}", a.delivery)
	private.HandleFunc("GET /v1/deliveries/{id}/attempts", a.attempts)
	private.HandleFunc("POST /v1/deliveries/{id}/replay", a.replay)
	m.Handle("/v1/", a.auth(private))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		// Every path parameter is checked before PostgreSQL sees it.
		m.ServeHTTP(&muxWriter{ResponseWriter: w}, r.WithContext(ctx))
	})
}
func (a *API) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o, err := a.Service.Authenticate(r.Context(), r.Header.Get("X-API-Key"))
		if err != nil {
			a.fail(w, err)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), orgKey{}, o)))
	})
}
func write(w http.ResponseWriter, status int, v any) {
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}
func writeError(w http.ResponseWriter, status int, code, message string) {
	write(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}
func (a *API) fail(w http.ResponseWriter, err error) {
	var validation application.ValidationError
	switch {
	case errors.As(err, &validation):
		writeError(w, 400, "validation_error", validation.Message)
	case errors.Is(err, domain.ErrUnauthorized):
		writeError(w, 401, "unauthorized", "invalid or revoked API key")
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, 404, "not_found", "resource not found")
	case errors.Is(err, domain.ErrConflict):
		writeError(w, 409, "idempotency_conflict", err.Error())
	case errors.Is(err, domain.ErrInvalidPayload):
		writeError(w, 400, "validation_error", err.Error())
	case errors.Is(err, domain.ErrReplayNotAllowed):
		writeError(w, 409, "replay_not_allowed", err.Error())
	case errors.Is(err, domain.ErrEndpointInactive):
		writeError(w, 409, "endpoint_inactive", err.Error())
	default:
		if a.Logger != nil {
			a.Logger.Error("request operation failed", "category", "storage_or_internal")
		}
		writeError(w, 503, "unavailable", "operation unavailable; retry later")
	}
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if ct := strings.Split(r.Header.Get("Content-Type"), ";")[0]; ct != "application/json" {
		writeError(w, 415, "unsupported_media_type", "use application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 70*1024)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			writeError(w, 413, "payload_too_large", "request exceeds 70 KiB")
		} else {
			writeError(w, 400, "invalid_json", "invalid JSON body or unknown fields")
		}
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		writeError(w, 400, "invalid_json", "exactly one JSON object is required")
		return false
	}
	return true
}

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func id(w http.ResponseWriter, r *http.Request) (string, bool) {
	v := r.PathValue("id")
	if !uuidPattern.MatchString(v) {
		writeError(w, 400, "validation_error", "invalid resource ID")
		return "", false
	}
	return v, true
}
func (a *API) createOrganization(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if a.AdminToken == "" || subtle.ConstantTimeCompare([]byte(token), []byte(a.AdminToken)) != 1 || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		writeError(w, 401, "unauthorized", "admin token required")
		return
	}
	var in struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &in) {
		return
	}
	o, k, key, err := a.Service.CreateOrganization(r.Context(), in.Name)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 201, map[string]any{"organization": o, "api_key": k, "key": key})
}
func (a *API) organization(w http.ResponseWriter, r *http.Request) {
	o, err := a.Service.Repo.Organization(r.Context(), org(r))
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, o)
}
func (a *API) createKey(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &in) {
		return
	}
	k, key, err := a.Service.CreateKey(r.Context(), org(r), in.Name)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 201, map[string]any{"api_key": k, "key": key})
}
func (a *API) revokeKey(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	if err := a.Service.Repo.RevokeKey(r.Context(), org(r), v); err != nil {
		a.fail(w, err)
		return
	}
	write(w, 204, nil)
}

type cursor struct {
	Time time.Time `json:"t"`
	ID   string    `json:"i"`
}

func page(w http.ResponseWriter, r *http.Request) (domain.Page, bool) {
	p := domain.Page{Limit: 50, EventType: r.URL.Query().Get("event_type")}
	q := r.URL.Query()
	if q.Get("limit") != "" {
		n, err := strconv.Atoi(q.Get("limit"))
		if err != nil || n < 1 || n > 100 {
			writeError(w, 400, "validation_error", "limit must be 1..100")
			return p, false
		}
		p.Limit = n
	}
	if encoded := q.Get("cursor"); encoded != "" {
		var c cursor
		b, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil || len(b) > 256 || json.Unmarshal(b, &c) != nil || c.Time.IsZero() || !uuidPattern.MatchString(c.ID) {
			writeError(w, 400, "validation_error", "invalid cursor")
			return p, false
		}
		p.BeforeTime = c.Time
		p.BeforeID = c.ID
	}
	for _, field := range []string{"from", "until"} {
		if value := q.Get(field); value != "" {
			t, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				writeError(w, 400, "validation_error", "invalid period; use RFC3339")
				return p, false
			}
			if field == "from" {
				p.From = &t
			} else {
				p.Until = &t
			}
		}
	}
	if p.From != nil && p.Until != nil && !p.From.Before(*p.Until) {
		writeError(w, 400, "validation_error", "from must be earlier than until")
		return p, false
	}
	p.Limit++
	return p, true
}
func next(t time.Time, id string) string {
	b, _ := json.Marshal(cursor{t, id})
	return base64.RawURLEncoding.EncodeToString(b)
}
func (a *API) keys(w http.ResponseWriter, r *http.Request) {
	p, ok := page(w, r)
	if !ok {
		return
	}
	items, err := a.Service.Repo.Keys(r.Context(), org(r), p)
	if err != nil {
		a.fail(w, err)
		return
	}
	c := ""
	if len(items) == p.Limit {
		items = items[:len(items)-1]
		last := items[len(items)-1]
		c = next(last.CreatedAt, last.ID)
	}
	write(w, 200, map[string]any{"items": items, "next_cursor": c})
}
func (a *API) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var in struct {
		URL         string `json:"url"`
		Description string `json:"description"`
		Enabled     *bool  `json:"enabled"`
	}
	if !decode(w, r, &in) {
		return
	}
	e := domain.Endpoint{URL: in.URL, Description: in.Description, Enabled: true}
	if in.Enabled != nil {
		e.Enabled = *in.Enabled
	}
	e, secret, err := a.Service.CreateEndpoint(r.Context(), org(r), e)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 201, map[string]any{"endpoint": e, "secret": secret})
}
func (a *API) endpoints(w http.ResponseWriter, r *http.Request) {
	p, ok := page(w, r)
	if !ok {
		return
	}
	items, err := a.Service.Repo.Endpoints(r.Context(), org(r), p)
	if err != nil {
		a.fail(w, err)
		return
	}
	c := ""
	if len(items) == p.Limit {
		items = items[:len(items)-1]
		last := items[len(items)-1]
		c = next(last.CreatedAt, last.ID)
	}
	write(w, 200, map[string]any{"items": items, "next_cursor": c})
}
func (a *API) endpoint(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	e, err := a.Service.Repo.Endpoint(r.Context(), org(r), v)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, e)
}
func (a *API) patchEndpoint(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	var in struct {
		URL         *string `json:"url"`
		Description *string `json:"description"`
		Enabled     *bool   `json:"enabled"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.URL == nil && in.Description == nil && in.Enabled == nil {
		writeError(w, 400, "validation_error", "provide url, description or enabled")
		return
	}
	e, err := a.Service.UpdateEndpoint(r.Context(), org(r), v, in.URL, in.Description, in.Enabled)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, e)
}
func (a *API) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	if err := a.Service.Repo.DeleteEndpoint(r.Context(), org(r), v); err != nil {
		a.fail(w, err)
		return
	}
	write(w, 204, nil)
}
func (a *API) setSubscriptions(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	var in struct {
		EventTypes []string `json:"event_types"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.EventTypes == nil {
		writeError(w, 400, "validation_error", "event_types array required")
		return
	}
	if err := a.Service.SetSubscriptions(r.Context(), org(r), v, in.EventTypes); err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, map[string]any{"event_types": in.EventTypes})
}
func (a *API) subscriptions(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	types, err := a.Service.Repo.Subscriptions(r.Context(), org(r), v)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, map[string]any{"event_types": types})
}
func (a *API) ingest(w http.ResponseWriter, r *http.Request) {
	var in struct {
		EventType      string          `json:"event_type"`
		IdempotencyKey string          `json:"idempotency_key"`
		Payload        json.RawMessage `json:"payload"`
	}
	if !decode(w, r, &in) {
		return
	}
	v, err := a.Service.Ingest(r.Context(), org(r), domain.Event{EventType: in.EventType, IdempotencyKey: in.IdempotencyKey, Payload: in.Payload})
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 202, map[string]string{"event_id": v, "status": "accepted"})
}
func (a *API) events(w http.ResponseWriter, r *http.Request) {
	p, ok := page(w, r)
	if !ok {
		return
	}
	items, err := a.Service.Repo.Events(r.Context(), org(r), p)
	if err != nil {
		a.fail(w, err)
		return
	}
	c := ""
	if len(items) == p.Limit {
		items = items[:len(items)-1]
		last := items[len(items)-1]
		c = next(last.CreatedAt, last.ID)
	}
	write(w, 200, map[string]any{"items": items, "next_cursor": c})
}
func (a *API) event(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	e, err := a.Service.Repo.Event(r.Context(), org(r), v)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, e)
}
