package kindenv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/local/distributed-webhook-platform/internal/devcheck"
	"github.com/local/distributed-webhook-platform/internal/security"
)

func (e *environment) validate(ctx context.Context) (result error) {
	values, err := readEnv(".env")
	if err != nil {
		return err
	}
	if _, err = e.kube(ctx, nil, true, "apply", "--dry-run=server", "-k", overlay); err != nil {
		return err
	}
	client, err := devcheck.NewClient(apiURL, values["ADMIN_TOKEN"])
	if err != nil {
		return err
	}
	if err = devcheck.Smoke(ctx, client); err != nil {
		return err
	}
	raw, err := e.kube(ctx, nil, false, "get", "deployment", "worker", "-o", "json")
	if err != nil {
		return err
	}
	var deployment struct{ Spec struct{ Replicas int } }
	if err = json.Unmarshal(raw, &deployment); err != nil {
		return err
	}
	restore := true
	defer func() {
		if !restore {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		result = errors.Join(result, e.scale(cleanup, deployment.Spec.Replicas))
	}()
	if err = e.scale(ctx, 3); err != nil {
		return err
	}
	if _, err = e.kube(ctx, nil, true, "delete", "pods", "-l", "app.kubernetes.io/name=worker", "--wait=true"); err != nil {
		return err
	}
	if err = e.waitRollout(ctx, "deployment/worker"); err != nil {
		return err
	}
	version := fmt.Sprintf("kind-%d", time.Now().UnixNano())
	image := "webhook-platform-tests:" + version
	if err = e.build(ctx, image, "deployments/kubernetes/tests/Dockerfile"); err != nil {
		return err
	}
	items, err := e.render(ctx, testsOverlay)
	if err != nil {
		return err
	}
	if len(items) != 1 {
		return errors.New("expected exactly one integration Job")
	}
	job := items[0]
	name := "webhook-integration-" + version
	metadata(job)["name"] = name
	setImage(job, image)
	if err = e.apply(ctx, items); err != nil {
		return err
	}
	if err = e.waitJob(ctx, name); err != nil {
		return err
	}
	if err = e.persistence(ctx, client); err != nil {
		return err
	}
	if err = e.scale(ctx, deployment.Spec.Replicas); err != nil {
		return err
	}
	restore = false
	fmt.Fprintln(e.out, "PASS: Kustomize server validation, API smoke, 3 Workers, pod replacement, integration Job and persistent database/broker data")
	return nil
}
func (e *environment) persistence(ctx context.Context, c *devcheck.Client) (result error) {
	suffix, err := security.Token()
	if err != nil {
		return err
	}
	var org devcheck.Organization
	if err = c.Request(ctx, "POST", "/v1/organizations", map[string]string{"name": "Kind validation " + suffix}, "", true, 201, &org); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		result = errors.Join(result, c.Request(cleanup, "DELETE", "/v1/api-keys/"+org.APIKey.ID, nil, org.Key, false, 204, nil))
	}()
	var event devcheck.Accepted
	if err = c.Request(ctx, "POST", "/v1/events", map[string]any{"event_type": "kind.persistence", "idempotency_key": suffix, "payload": map[string]bool{"persistent": true}}, org.Key, false, 202, &event); err != nil {
		return err
	}
	marker := "/var/lib/rabbitmq/kind-validation-" + suffix
	if _, err = e.kube(ctx, []byte(suffix), false, "exec", "-i", "rabbitmq-0", "--", "tee", marker); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err := e.kube(cleanup, nil, false, "exec", "rabbitmq-0", "--", "rm", "-f", marker)
		result = errors.Join(result, err)
	}()
	for _, resource := range []string{"deployment/api", "statefulset/postgres", "statefulset/rabbitmq"} {
		if _, err = e.kube(ctx, nil, true, "rollout", "restart", resource); err != nil {
			return err
		}
		if err = e.waitRollout(ctx, resource); err != nil {
			return err
		}
		if err = e.waitApplications(ctx); err != nil {
			return err
		}
		var stored struct {
			ID      string          `json:"id"`
			Payload map[string]bool `json:"payload"`
		}
		if err = c.Request(ctx, "GET", "/v1/events/"+event.EventID, nil, org.Key, false, 200, &stored); err != nil {
			return err
		}
		if stored.ID != event.EventID || !stored.Payload["persistent"] {
			return errors.New("event did not survive pod replacement")
		}
	}
	raw, err := e.kube(ctx, nil, false, "exec", "rabbitmq-0", "--", "cat", marker)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(raw)) != suffix {
		return errors.New("RabbitMQ volume marker did not survive pod replacement")
	}
	return nil
}
func (e *environment) waitApplications(ctx context.Context) error {
	for _, name := range []string{"api", "outbox-publisher", "worker"} {
		if err := e.waitRollout(ctx, "deployment/"+name); err != nil {
			return err
		}
	}
	return nil
}
