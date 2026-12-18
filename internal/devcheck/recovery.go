package devcheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

func compose(ctx context.Context, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker compose %s: %w", strings.Join(args, " "), err)
	}
	return nil
}
func waitReady(ctx context.Context, c *Client) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		if err := c.Request(ctx, "GET", "/health/ready", nil, "", false, 200, nil); err == nil {
			return nil
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("waiting for readiness: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

// withStopped restores the service even when an assertion fails or the check is canceled.
func withStopped(ctx context.Context, service string, check func() error) (err error) {
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		err = errors.Join(err, compose(cleanup, "start", service))
	}()
	if err = compose(ctx, "stop", "--timeout", "25", service); err != nil {
		return err
	}
	return check()
}
func checkExit(ctx context.Context) error {
	cmd := exec.CommandContext(ctx, "docker", "compose", "ps", "--all", "--quiet", "api")
	raw, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("find API container: %w", err)
	}
	id := strings.TrimSpace(string(raw))
	if id == "" || strings.ContainsAny(id, "\r\n") {
		return errors.New("expected exactly one API container")
	}
	cmd = exec.CommandContext(ctx, "docker", "inspect", "--format", "{{json .State}}", id)
	raw, err = cmd.Output()
	if err != nil {
		return fmt.Errorf("inspect API exit: %w", err)
	}
	var state struct {
		ExitCode  int
		OOMKilled bool
		Running   bool
	}
	if err = json.Unmarshal(raw, &state); err != nil {
		return errors.New("invalid container state response")
	}
	if state.Running || state.ExitCode != 0 || state.OOMKilled {
		return errors.New("API did not stop cleanly")
	}
	return nil
}
func Recovery(ctx context.Context, c *Client) (err error) {
	if err = waitReady(ctx, c); err != nil {
		return err
	}
	org, err := c.organization(ctx, "Recovery")
	if err != nil {
		return err
	}
	revoked := false
	defer func() {
		if !revoked {
			err = errors.Join(err, c.revoke(org))
		}
	}()
	var event Accepted
	err = withStopped(ctx, "rabbitmq", func() error {
		if err := c.Request(ctx, "GET", "/health/ready", nil, "", false, 503, nil); err != nil {
			return err
		}
		if err := c.Request(ctx, "GET", "/health/live", nil, "", false, 200, nil); err != nil {
			return err
		}
		id, err := unique()
		if err != nil {
			return err
		}
		body := map[string]any{"event_type": "recovery", "idempotency_key": id, "payload": map[string]bool{"durable": true}}
		if err := c.Request(ctx, "POST", "/v1/events", body, org.Key, false, 202, &event); err != nil {
			return err
		}
		if event.EventID == "" || event.Status != "accepted" {
			return errors.New("invalid accepted event response")
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err = waitReady(ctx, c); err != nil {
		return err
	}
	if err = withStopped(ctx, "api", func() error { return checkExit(ctx) }); err != nil {
		return err
	}
	if err = waitReady(ctx, c); err != nil {
		return err
	}
	var stored struct {
		ID      string          `json:"id"`
		Payload map[string]bool `json:"payload"`
	}
	if err = c.Request(ctx, "GET", "/v1/events/"+event.EventID, nil, org.Key, false, 200, &stored); err != nil {
		return err
	}
	if stored.ID != event.EventID || len(stored.Payload) != 1 || !stored.Payload["durable"] {
		return errors.New("event did not survive API restart")
	}
	if err = c.revoke(org); err != nil {
		return err
	}
	revoked = true
	fmt.Println("PASS: real broker outage, durable ingestion, broker recovery, SIGTERM exit=0 and event read after API restart")
	return nil
}
