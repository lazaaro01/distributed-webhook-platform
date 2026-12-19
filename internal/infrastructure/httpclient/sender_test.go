package httpclient

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/security"
)

type dns struct {
	calls  atomic.Int32
	rebind bool
}

func (d *dns) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	if d.calls.Add(1) > 1 && d.rebind {
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
}
func TestSignedDeliveryAndPinnedDNS(t *testing.T) {
	payload := []byte("{\n  \"amount\": 150.0\n}")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if string(raw) != string(payload) {
			t.Error("original bytes changed")
		}
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Webhook-ID") != "event" || r.Header.Get("X-Webhook-Delivery") != "delivery" {
			t.Error("missing headers")
		}
		mac := hmac.New(sha256.New, []byte("shared-secret"))
		mac.Write([]byte(r.Header.Get("X-Webhook-Timestamp") + "."))
		mac.Write(raw)
		if r.Header.Get("X-Webhook-Signature") != hex.EncodeToString(mac.Sum(nil)) {
			t.Error("invalid signature")
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	dialed := ""
	sender := NewWithDialer(security.URLValidator{Resolver: &dns{}}, time.Second, 32, func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialed = addr
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	})
	result := sender.Send(context.Background(), domain.DeliveryTask{ID: "delivery", EventID: "event", URL: "http://receiver.example/hook", Payload: payload}, "shared-secret")
	if result.Status != 204 || result.Error != "" {
		t.Fatalf("%+v", result)
	}
	if dialed != "8.8.8.8:80" {
		t.Fatalf("DNS was not pinned: %s", dialed)
	}
	if Signature("different", "123", payload) == Signature("shared-secret", "123", payload) {
		t.Fatal("signature ignores secret")
	}
}

func TestHTTPSPreservesHostnameAndVerifiesCertificate(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	cert := server.Certificate()
	if len(cert.DNSNames) == 0 {
		t.Fatal("test certificate has no DNS identity")
	}
	host := cert.DNSNames[0]
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	s := NewWithDialer(security.URLValidator{Resolver: &dns{}, Production: true}, time.Second, 32, func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "8.8.8.8:443" {
			t.Error("dial was not pinned")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	})
	s.Client.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	task := domain.DeliveryTask{URL: "https://" + host + "/hook", Payload: []byte(`{}`)}
	if r := s.Send(context.Background(), task, "secret"); r.Status != 204 || r.Error != "" {
		t.Fatalf("valid TLS identity failed: %+v", r)
	}
	task.URL = "https://wrong-identity.example/hook"
	if r := s.Send(context.Background(), task, "secret"); r.Error == "" {
		t.Fatal("invalid TLS identity accepted")
	}
}
func TestRebindingAndPrivateDestinations(t *testing.T) {
	for _, raw := range []string{"http://receiver.example", "http://127.0.0.1", "http://169.254.169.254", "http://[::1]"} {
		t.Run(raw, func(t *testing.T) {
			dialed := false
			s := NewWithDialer(security.URLValidator{Resolver: &dns{rebind: true}}, time.Second, 32, func(context.Context, string, string) (net.Conn, error) { dialed = true; return nil, nil })
			result := s.Send(context.Background(), domain.DeliveryTask{URL: raw, Payload: []byte(`{}`)}, "secret")
			if result.Error == "" || dialed {
				t.Fatal("unsafe connection attempted")
			}
		})
	}
}
func TestRedirectTimeoutAndBoundedResponse(t *testing.T) {
	for _, mode := range []string{"redirect", "timeout", "large", "server-error"} {
		t.Run(mode, func(t *testing.T) {
			followed := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				if r.URL.Path == "/redirected" {
					followed = true
				}
				switch mode {
				case "redirect":
					http.Redirect(w, r, "/redirected", 302)
				case "timeout":
					select {
					case <-r.Context().Done():
					case <-time.After(500 * time.Millisecond):
					}
				case "large":
					w.Write([]byte(strings.Repeat("secret", 1024)))
				case "server-error":
					w.WriteHeader(503)
				}
			}))
			defer server.Close()
			s := NewWithDialer(security.URLValidator{Resolver: &dns{}}, 100*time.Millisecond, 16, func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
			})
			r := s.Send(context.Background(), domain.DeliveryTask{URL: "http://receiver.example/", Payload: []byte(`{}`)}, "secret")
			if followed {
				t.Fatal("redirect followed")
			}
			if mode == "large" {
				if r.Error != "" || r.Status != 200 {
					t.Fatal(r)
				}
			} else if r.Error == "" {
				t.Fatal("failure accepted")
			}
		})
	}
}
