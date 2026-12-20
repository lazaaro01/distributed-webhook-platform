package kindenv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func (e *environment) cluster(ctx context.Context) error {
	raw, err := e.command(ctx, nil, false, "kind", "get", "clusters")
	if err != nil {
		return err
	}
	exists := false
	for _, name := range strings.Fields(string(raw)) {
		if name == cluster {
			exists = true
		}
	}
	if err = os.MkdirAll(filepath.Dir(e.kubeconfig), 0700); err != nil {
		return err
	}
	if !exists {
		_, err = e.command(ctx, nil, true, "kind", "create", "cluster", "--name", cluster, "--config", "deployments/kubernetes/kind.yaml", "--kubeconfig", e.kubeconfig, "--wait", "180s")
	} else {
		_, err = e.command(ctx, nil, true, "kind", "export", "kubeconfig", "--name", cluster, "--kubeconfig", e.kubeconfig)
	}
	if err != nil {
		return err
	}
	return os.Chmod(e.kubeconfig, 0600)
}
func (e *environment) build(ctx context.Context, image, file string) error {
	if _, err := e.command(ctx, nil, true, "docker", "build", "-f", file, "-t", image, "."); err != nil {
		return err
	}
	_, err := e.command(ctx, nil, true, "kind", "load", "docker-image", "--name", cluster, image)
	return err
}
func (e *environment) quiesce(ctx context.Context) error {
	raw, err := e.kube(ctx, nil, false, "get", "deployments", "-l", "app.kubernetes.io/part-of="+cluster, "-o", "json")
	if err != nil {
		return err
	}
	items, err := objects(raw)
	if err != nil {
		return err
	}
	for _, item := range items {
		name, _ := metadata(item)["name"].(string)
		if name != "worker" && name != "outbox-publisher" {
			continue
		}
		if _, err = e.kube(ctx, nil, true, "scale", "deployment/"+name, "--replicas=0"); err != nil {
			return err
		}
		wait, cancel := context.WithTimeout(ctx, 60*time.Second)
		for {
			raw, err := e.kube(wait, nil, false, "get", "pods", "-l", "app.kubernetes.io/name="+name, "-o", "json")
			if err != nil {
				cancel()
				return err
			}
			pods, err := objects(raw)
			if err != nil {
				cancel()
				return err
			}
			if len(pods) == 0 {
				break
			}
			select {
			case <-wait.Done():
				cancel()
				return wait.Err()
			case <-time.After(time.Second):
			}
		}
		cancel()
	}
	return nil
}
func (e *environment) up(ctx context.Context) error {
	values, err := readEnv(".env")
	if err != nil {
		return err
	}
	if err = e.cluster(ctx); err != nil {
		return err
	}
	version := fmt.Sprintf("kind-%d", time.Now().UnixNano())
	image := "webhook-platform:" + version
	if err = e.build(ctx, image, "deployments/docker/Dockerfile"); err != nil {
		return err
	}
	items, err := e.render(ctx, overlay)
	if err != nil {
		return err
	}
	raw, err := e.kube(ctx, nil, false, "get", "namespace", namespace, "--ignore-not-found", "-o", "json")
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(raw)) != "" {
		var ns object
		if err = json.Unmarshal(raw, &ns); err != nil {
			return err
		}
		labels, _ := metadata(ns)["labels"].(map[string]any)
		if labels["app.kubernetes.io/part-of"] != cluster {
			return errors.New("namespace already exists without project ownership label")
		}
	}
	bootstrap := selectStage(items, "bootstrap")
	for _, item := range bootstrap {
		if item["kind"] == "Namespace" {
			if err = e.apply(ctx, []object{item}); err != nil {
				return err
			}
		}
	}
	if err = e.apply(ctx, bootstrap); err != nil {
		return err
	}
	if err = e.secrets(ctx, values); err != nil {
		return err
	}
	if err = e.apply(ctx, selectStage(items, "infrastructure")); err != nil {
		return err
	}
	for _, name := range []string{"statefulset/postgres", "statefulset/rabbitmq"} {
		if err = e.waitRollout(ctx, name); err != nil {
			return err
		}
	}
	if err = e.quiesce(ctx); err != nil {
		return err
	}
	migrations := selectStage(items, "migration")
	if len(migrations) != 1 {
		return errors.New("expected exactly one migration Job")
	}
	job := migrations[0]
	name := "webhook-migrate-" + version
	metadata(job)["name"] = name
	setImage(job, image)
	if err = e.apply(ctx, []object{job}); err != nil {
		return err
	}
	if err = e.waitJob(ctx, name); err != nil {
		return err
	}
	apps := selectStage(items, "application")
	for _, item := range apps {
		setImage(item, image)
	}
	if err = e.apply(ctx, apps); err != nil {
		return err
	}
	for _, name := range []string{"api", "outbox-publisher", "worker"} {
		if err = e.waitRollout(ctx, "deployment/"+name); err != nil {
			return err
		}
	}
	fmt.Fprintln(e.out, "kind environment ready:", apiURL)
	fmt.Fprintln(e.out, "Kubeconfig:", e.kubeconfig)
	return nil
}
