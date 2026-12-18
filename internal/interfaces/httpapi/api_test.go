package httpapi

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealth(t *testing.T) {
	a := API{Ready: func(context.Context) error { return errors.New("down") }}
	h := a.Handler()
	for path, want := range map[string]int{"/health/live": 200, "/health/ready": 503} {
		r := httptest.NewRequest("GET", path, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s = %d", path, w.Code)
		}
	}
}
func TestDecode(t *testing.T) {
	for _, body := range []string{`{"unknown":1}`, `{} {}`, `{`, strings.Repeat("x", 72*1024)} {
		r := httptest.NewRequest("POST", "/", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		var in struct {
			Name string `json:"name"`
		}
		if decode(w, r, &in) {
			t.Fatalf("accepted %d-byte body", len(body))
		}
	}
}
func TestPageValidation(t *testing.T) {
	for _, q := range []string{"limit=0", "limit=101", "cursor=garbage", "from=bad", "from=2026-01-02T00:00:00Z&until=2026-01-01T00:00:00Z"} {
		r := httptest.NewRequest("GET", "/?"+q, nil)
		if _, ok := page(httptest.NewRecorder(), r); ok {
			t.Fatal(q)
		}
	}
}

func TestUnknownRouteUsesJSON(t *testing.T) {
	a := API{}
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/unknown", nil))
	if w.Code != 404 || w.Header().Get("Content-Type") != "application/json" || !strings.Contains(w.Body.String(), `"code":"not_found"`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}
