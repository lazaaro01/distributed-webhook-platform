// Package devcheck contains checks against a running development environment.
package devcheck

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type Client struct {
	BaseURL, AdminToken string
	HTTP                *http.Client
}
type Organization struct {
	Key    string `json:"key"`
	APIKey struct {
		ID string `json:"id"`
	} `json:"api_key"`
}
type Accepted struct {
	EventID string `json:"event_id"`
	Status  string `json:"status"`
}

func NewClient(base, admin string) (*Client, error) {
	if base == "" {
		base = "http://localhost:8080"
	}
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("invalid API_URL")
	}
	if admin == "" {
		return nil, errors.New("ADMIN_TOKEN required; export .env in the WSL terminal")
	}
	return &Client{BaseURL: strings.TrimRight(base, "/"), AdminToken: admin, HTTP: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) Request(ctx context.Context, method, path string, body any, key string, admin bool, status int, out any) error {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, bytes.NewReader(data))
	if err != nil {
		return errors.New("cannot construct check request")
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	if admin {
		req.Header.Set("Authorization", "Bearer "+c.AdminToken)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: HTTP request failed: %w", method, path, err)
	}
	defer resp.Body.Close()
	// Error bodies may contain credentials. Report only method, route and status.
	if resp.StatusCode != status {
		return fmt.Errorf("%s %s: HTTP %d, expected %d", method, path, resp.StatusCode, status)
	}
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return fmt.Errorf("%s %s: cannot read response", method, path)
	}
	if len(raw) > limit {
		return errors.New("check response exceeds 1 MiB")
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%s %s: invalid JSON response", method, path)
		}
	}
	return nil
}
func unique() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func (c *Client) organization(ctx context.Context, name string) (Organization, error) {
	var org Organization
	suffix, err := unique()
	if err != nil {
		return org, err
	}
	err = c.Request(ctx, "POST", "/v1/organizations", map[string]string{"name": name + " " + suffix}, "", true, 201, &org)
	if err == nil && (org.Key == "" || org.APIKey.ID == "") {
		err = errors.New("organization response missing credentials")
	}
	return org, err
}
func (c *Client) revoke(org Organization) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return c.Request(ctx, "DELETE", "/v1/api-keys/"+org.APIKey.ID, nil, org.Key, false, 204, nil)
}

// Main owns cancellation and exit status; checks finish deferred cleanup before exit.
func Main(check func(context.Context, *Client) error) {
	if err := run(check); err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
}
func run(check func(context.Context, *Client) error) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()
	client, err := NewClient(os.Getenv("API_URL"), os.Getenv("ADMIN_TOKEN"))
	if err != nil {
		return err
	}
	return check(ctx, client)
}
