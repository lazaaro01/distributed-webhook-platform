package httpclient

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/security"
)

type Sender struct {
	Client        *http.Client
	URLs          security.URLValidator
	Timeout       time.Duration
	ResponseLimit int64
}

func Signature(secret, timestamp string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(timestamp + "."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}
func New(urls security.URLValidator, timeout time.Duration, limit int64) *Sender {
	dialer := &net.Dialer{Timeout: timeout}
	return NewWithDialer(urls, timeout, limit, dialer.DialContext)
}

// NewWithDialer supports deterministic network tests; production always uses New.
func NewWithDialer(urls security.URLValidator, timeout time.Duration, limit int64, dial func(context.Context, string, string) (net.Conn, error)) *Sender {
	transport := &http.Transport{Proxy: nil, DisableKeepAlives: true, MaxResponseHeaderBytes: 16 * 1024, TLSHandshakeTimeout: timeout, ResponseHeaderTimeout: timeout, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}}
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errors.New("invalid dial address")
		}
		scheme := "http"
		if urls.Production {
			scheme = "https"
		}
		ips, err := urls.Resolve(ctx, scheme+"://"+addr)
		if err != nil {
			return nil, err
		}
		for _, ip := range ips {
			conn, err := dial(ctx, "tcp", net.JoinHostPort(ip.Unmap().String(), port))
			if err == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		return nil, errors.New("connection failed")
	}
	return &Sender{Client: &http.Client{Transport: transport, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, URLs: urls, Timeout: timeout, ResponseLimit: limit}
}
func (s *Sender) Send(ctx context.Context, task domain.DeliveryTask, secret string) domain.DeliveryResult {
	start := time.Now()
	r := domain.DeliveryResult{}
	ctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	if err := s.URLs.Validate(ctx, task.URL); err != nil {
		r.Error = "destination_rejected"
		if errors.Is(err, security.ErrDNSResolution) {
			r.Error = "connection_error"
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			r.Error = "timeout"
		}
		r.Duration = time.Since(start)
		return r
	}
	req, err := http.NewRequestWithContext(ctx, "POST", task.URL, bytes.NewReader(task.Payload))
	if err != nil {
		r.Error = "invalid_destination"
		r.Duration = time.Since(start)
		return r
	}
	stamp := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-ID", task.EventID)
	req.Header.Set("X-Webhook-Delivery", task.ID)
	req.Header.Set("X-Webhook-Timestamp", stamp)
	req.Header.Set("X-Webhook-Signature", Signature(secret, stamp, task.Payload))
	response, err := s.Client.Do(req)
	if err != nil {
		r.Error = "connection_error"
		if errors.Is(err, security.ErrDestinationRejected) {
			r.Error = "destination_rejected"
		}
		var n net.Error
		if errors.As(err, &n) && n.Timeout() {
			r.Error = "timeout"
		}
		r.Duration = time.Since(start)
		return r
	}
	defer response.Body.Close()
	r.Status = response.StatusCode
	if r.Status == 429 {
		r.RetryAfter = ParseRetryAfter(response.Header.Get("Retry-After"), time.Now())
	}
	// Never persist destination bodies: they can contain secrets. Bound even discarded bytes.
	if _, err = io.Copy(io.Discard, io.LimitReader(response.Body, s.ResponseLimit)); err != nil {
		r.Error = "response_read_error"
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			r.Error = "timeout"
		}
	} else if r.Status < 200 || r.Status >= 300 {
		r.Error = "http_status"
	}
	r.Duration = time.Since(start)
	return r
}
