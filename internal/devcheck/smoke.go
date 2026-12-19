package devcheck

import (
	"context"
	"errors"
	"fmt"
)

func Smoke(ctx context.Context, c *Client) (err error) {
	for _, path := range []string{"/health/live", "/health/ready"} {
		if err := c.Request(ctx, "GET", path, nil, "", false, 200, nil); err != nil {
			return err
		}
	}
	org, err := c.organization(ctx, "Smoke")
	if err != nil {
		return err
	}
	revoked := false
	defer func() {
		if !revoked {
			err = errors.Join(err, c.revoke(org))
		}
	}()
	var endpoint struct {
		Endpoint struct {
			ID string `json:"id"`
		} `json:"endpoint"`
		Secret string `json:"secret"`
	}
	if err = c.Request(ctx, "POST", "/v1/endpoints", map[string]any{"url": "https://1.1.1.1/webhook-smoke", "enabled": false}, org.Key, false, 201, &endpoint); err != nil {
		return err
	}
	if endpoint.Endpoint.ID == "" || endpoint.Secret == "" {
		return errors.New("endpoint response missing ID or secret")
	}
	path := "/v1/endpoints/" + endpoint.Endpoint.ID
	if err = c.Request(ctx, "PUT", path+"/subscriptions", map[string]any{"event_types": []string{"smoke.created"}}, org.Key, false, 200, nil); err != nil {
		return err
	}
	id, err := unique()
	if err != nil {
		return err
	}
	payload := map[string]bool{"ok": true}
	body := map[string]any{"event_type": "smoke.created", "idempotency_key": id, "payload": payload}
	var event, duplicate Accepted
	if err = c.Request(ctx, "POST", "/v1/events", body, org.Key, false, 202, &event); err != nil {
		return err
	}
	if event.EventID == "" || event.Status != "accepted" {
		return errors.New("invalid accepted event response")
	}
	if err = c.Request(ctx, "POST", "/v1/events", body, org.Key, false, 202, &duplicate); err != nil {
		return err
	}
	if duplicate.EventID != event.EventID {
		return errors.New("duplicate created a new event")
	}
	payload["ok"] = false
	if err = c.Request(ctx, "POST", "/v1/events", body, org.Key, false, 409, nil); err != nil {
		return err
	}
	var stored struct {
		ID      string          `json:"id"`
		Payload map[string]bool `json:"payload"`
	}
	if err = c.Request(ctx, "GET", "/v1/events/"+event.EventID, nil, org.Key, false, 200, &stored); err != nil {
		return err
	}
	if stored.ID != event.EventID || len(stored.Payload) != 1 || !stored.Payload["ok"] {
		return errors.New("persisted payload differs from accepted event")
	}
	var deliveries struct {
		Items []any `json:"items"`
	}
	if err = c.Request(ctx, "GET", "/v1/deliveries?status=dead_letter", nil, org.Key, false, 200, &deliveries); err != nil {
		return err
	}
	if len(deliveries.Items) != 0 {
		return errors.New("disabled endpoint unexpectedly created deliveries")
	}
	for _, suffix := range []string{"", "/attempts"} {
		if err = c.Request(ctx, "GET", "/v1/deliveries/"+event.EventID+suffix, nil, org.Key, false, 404, nil); err != nil {
			return err
		}
	}
	if err = c.Request(ctx, "POST", "/v1/deliveries/"+event.EventID+"/replay", nil, org.Key, false, 404, nil); err != nil {
		return err
	}
	if err = c.Request(ctx, "DELETE", path, nil, org.Key, false, 204, nil); err != nil {
		return err
	}
	if err = c.Request(ctx, "GET", path, nil, org.Key, false, 404, nil); err != nil {
		return err
	}
	if err = c.revoke(org); err != nil {
		return err
	}
	revoked = true
	if err = c.Request(ctx, "GET", "/v1/organizations/me", nil, org.Key, false, 401, nil); err != nil {
		return err
	}
	fmt.Println("PASS: live/readiness, organization, endpoint, subscriptions, durable ingestion, idempotency, conflict, soft delete, revocation")
	return nil
}
