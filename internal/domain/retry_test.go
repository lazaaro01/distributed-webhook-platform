package domain

import (
	"testing"
	"time"
)

func TestBackoffJitterAndCap(t *testing.T) {
	p := DefaultRetryPolicy()
	for _, tc := range []struct {
		attempt int
		base    time.Duration
	}{{1, 5 * time.Second}, {2, 10 * time.Second}, {3, 20 * time.Second}, {8, 640 * time.Second}, {1000, time.Hour}} {
		for _, sample := range []float64{0, 0.25, 0.5, 0.999} {
			d := p.Delay(tc.attempt, sample)
			if d < tc.base/2 || d > tc.base {
				t.Fatalf("attempt %d delay %s", tc.attempt, d)
			}
		}
		if p.Delay(tc.attempt, 0) == p.Delay(tc.attempt, 0.999) {
			t.Fatal("jitter ignored")
		}
	}
	if !p.Valid() {
		t.Fatal("default invalid")
	}
	p.Initial = 2 * time.Hour
	if p.Valid() {
		t.Fatal("invalid interval accepted")
	}
}
func TestRetryClassificationAndBudget(t *testing.T) {
	p := DefaultRetryPolicy()
	cases := []struct {
		name string
		r    DeliveryResult
		want string
	}{
		{"success", DeliveryResult{Status: 204}, "succeeded"},
		{"bad-request", DeliveryResult{Status: 400, Error: "http_status"}, "failed"},
		{"unauthorized", DeliveryResult{Status: 401, Error: "http_status"}, "failed"},
		{"redirect", DeliveryResult{Status: 302, Error: "http_status"}, "failed"},
		{"408", DeliveryResult{Status: 408, Error: "http_status"}, "retrying"},
		{"429", DeliveryResult{Status: 429, Error: "http_status"}, "retrying"},
		{"503", DeliveryResult{Status: 503, Error: "http_status"}, "retrying"},
		{"connection", DeliveryResult{Error: "connection_error"}, "retrying"},
		{"timeout", DeliveryResult{Error: "timeout"}, "retrying"},
		{"body-timeout", DeliveryResult{Status: 200, Error: "timeout"}, "retrying"},
		{"read-error", DeliveryResult{Status: 200, Error: "response_read_error"}, "retrying"},
		{"interrupted", DeliveryResult{Error: "interrupted_unknown_outcome"}, "retrying"},
		{"ssrf", DeliveryResult{Error: "destination_rejected"}, "failed"},
		{"disabled", DeliveryResult{Error: "endpoint_disabled"}, "failed"},
		{"secret", DeliveryResult{Error: "secret_decryption_failed"}, "failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Decide(1, tc.r, 0.5); got.Status != tc.want {
				t.Fatalf("%+v", got)
			}
			want := tc.want
			if want == "retrying" {
				want = "dead_letter"
			}
			if got := p.Decide(8, tc.r, 0.5); got.Status != want {
				t.Fatalf("last attempt: %+v", got)
			}
		})
	}
	r := DeliveryResult{Status: 429, Error: "http_status", RetryAfter: 2 * time.Hour}
	if d := p.Decide(1, r, 0).Delay; d != time.Hour {
		t.Fatal("Retry-After unbounded", d)
	}
	r.RetryAfter = time.Minute
	if d := p.Decide(1, r, 0).Delay; d != time.Minute {
		t.Fatal("Retry-After ignored", d)
	}
	r.RetryAfter = time.Second
	if d := p.Decide(1, r, 0).Delay; d < 2500*time.Millisecond {
		t.Fatal("Retry-After reduced backoff")
	}
}
