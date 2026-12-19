package httpapi

import (
	"net/http"

	"github.com/local/distributed-webhook-platform/internal/domain"
)

func deliveryPage(w http.ResponseWriter, r *http.Request) (domain.Page, bool) {
	p, ok := page(w, r)
	if !ok {
		return p, false
	}
	p.Status = r.URL.Query().Get("status")
	p.EndpointID = r.URL.Query().Get("endpoint_id")
	switch p.Status {
	case "", "pending", "processing", "succeeded", "retrying", "failed", "dead_letter":
	default:
		writeError(w, 400, "validation_error", "invalid delivery status")
		return p, false
	}
	if p.EndpointID != "" && !uuidPattern.MatchString(p.EndpointID) {
		writeError(w, 400, "validation_error", "invalid endpoint_id")
		return p, false
	}
	return p, true
}
func (a *API) deliveries(w http.ResponseWriter, r *http.Request) {
	p, ok := deliveryPage(w, r)
	if !ok {
		return
	}
	items, err := a.Service.Repo.Deliveries(r.Context(), org(r), p)
	if err != nil {
		a.fail(w, err)
		return
	}
	cursor := ""
	if len(items) == p.Limit {
		items = items[:len(items)-1]
		last := items[len(items)-1]
		cursor = next(last.CreatedAt, last.ID)
	}
	write(w, 200, map[string]any{"items": items, "next_cursor": cursor})
}
func (a *API) delivery(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	item, err := a.Service.Repo.Delivery(r.Context(), org(r), v)
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 200, item)
}
func (a *API) attempts(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	p, ok := page(w, r)
	if !ok {
		return
	}
	items, err := a.Service.Repo.Attempts(r.Context(), org(r), v, p)
	if err != nil {
		a.fail(w, err)
		return
	}
	cursor := ""
	if len(items) == p.Limit {
		items = items[:len(items)-1]
		last := items[len(items)-1]
		cursor = next(last.AttemptedAt, last.ID)
	}
	write(w, 200, map[string]any{"items": items, "next_cursor": cursor})
}
func (a *API) replay(w http.ResponseWriter, r *http.Request) {
	v, ok := id(w, r)
	if !ok {
		return
	}
	if r.ContentLength != 0 {
		var empty struct{}
		if !decode(w, r, &empty) {
			return
		}
	}
	replay, err := a.Service.Replay(r.Context(), org(r), v, r.Header.Get("Idempotency-Key"))
	if err != nil {
		a.fail(w, err)
		return
	}
	write(w, 202, replay)
}
