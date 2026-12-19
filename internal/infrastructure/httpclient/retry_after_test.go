package httpclient

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/security"
)

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"", 0}, {"-1", 0}, {"nonsense", 0}, {"1.5", 0}, {"0", 0}, {" 12 ", 12 * time.Second}, {"3601", time.Hour}, {"999999999999999999999999", time.Hour},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute}, {now.Add(-time.Minute).Format(http.TimeFormat), 0}, {now.Add(24 * time.Hour).Format(http.TimeFormat), time.Hour},
	} {
		if got := ParseRetryAfter(tc.raw, now); got != tc.want {
			t.Fatalf("%q = %s want %s", tc.raw, got, tc.want)
		}
	}
}

type brokenDNS struct{}

func (brokenDNS) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, errors.New("temporary resolver failure")
}
func TestTemporaryDNSFailureIsRetryable(t *testing.T) {
	sender := New(security.URLValidator{Resolver: brokenDNS{}}, time.Second, 10)
	r := sender.Send(context.Background(), domain.DeliveryTask{URL: "http://receiver.example"}, "secret")
	if r.Error != "connection_error" {
		t.Fatal("DNS failure treated as permanent", r)
	}
}

type slowDNS struct{}

func (slowDNS) LookupNetIP(ctx context.Context, _, _ string) ([]netip.Addr, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func TestDNSDeadlineRecordedAsTimeout(t *testing.T) {
	sender := New(security.URLValidator{Resolver: slowDNS{}}, 20*time.Millisecond, 10)
	r := sender.Send(context.Background(), domain.DeliveryTask{URL: "http://receiver.example"}, "secret")
	if r.Error != "timeout" {
		t.Fatal("DNS deadline not recorded as timeout", r)
	}
}
func TestSenderCapturesRetryAfter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Header().Set("Retry-After", "60"); w.WriteHeader(429) }))
	defer server.Close()
	sender := NewWithDialer(security.URLValidator{Resolver: &dns{}}, time.Second, 32, func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	})
	r := sender.Send(context.Background(), domain.DeliveryTask{URL: "http://receiver.example"}, "secret")
	if r.Status != 429 || r.RetryAfter != time.Minute {
		t.Fatal(r)
	}
}
