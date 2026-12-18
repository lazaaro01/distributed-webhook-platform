package devcheck

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestAuthenticatesAndDecodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "tenant-key" || r.Header.Get("Authorization") != "Bearer admin-token" {
			t.Error("missing credentials")
		}
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("invalid request")
		}
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"event_id":"event-1","status":"accepted"}`))
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "admin-token")
	if err != nil {
		t.Fatal(err)
	}
	var out Accepted
	if err = c.Request(context.Background(), "POST", "/event", map[string]bool{"ok": true}, "tenant-key", true, 202, &out); err != nil {
		t.Fatal(err)
	}
	if out.EventID != "event-1" || out.Status != "accepted" {
		t.Fatal("response not decoded")
	}
}
func TestRequestRejectsUnsafeResponses(t *testing.T) {
	cases := []struct {
		name, body   string
		status, want int
		decode       bool
	}{
		{"status", "sensitive-key-from-response", 500, 200, false},
		{"malformed", "not-json", 200, 200, true},
		{"oversized", strings.Repeat("x", (1<<20)+1), 200, 200, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			c, err := NewClient(server.URL, "admin-token")
			if err != nil {
				t.Fatal(err)
			}
			var out any
			var target any
			if tc.decode {
				target = &out
			}
			err = c.Request(context.Background(), "GET", "/", nil, "", false, tc.want, target)
			if err == nil {
				t.Fatal("unsafe response accepted")
			}
			if strings.Contains(err.Error(), "sensitive-key-from-response") {
				t.Fatal("response leaked in error")
			}
		})
	}
}
func TestRequestDoesNotRedirectCredentials(t *testing.T) {
	reached := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached = true }))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 302) }))
	defer server.Close()
	c, err := NewClient(server.URL, "admin")
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Request(context.Background(), "GET", "/", nil, "key", true, 200, nil); err == nil {
		t.Fatal("redirect accepted")
	}
	if reached {
		t.Fatal("followed redirect")
	}
}
func TestConfigurationAndCancellation(t *testing.T) {
	for _, base := range []string{"file:///tmp", "http://user:pass@example.com", "https://example.com?token=secret"} {
		if _, err := NewClient(base, "admin"); err == nil {
			t.Fatal("invalid base URL accepted")
		}
	}
	if _, err := NewClient("", ""); err == nil {
		t.Fatal("missing admin token accepted")
	}
	c, err := NewClient("http://127.0.0.1:1", "admin")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = c.Request(ctx, "GET", "/", nil, "", false, 200, nil); err == nil {
		t.Fatal("cancellation ignored")
	}
	if err = waitReady(ctx, c); err == nil {
		t.Fatal("readiness cancellation ignored")
	}
}
