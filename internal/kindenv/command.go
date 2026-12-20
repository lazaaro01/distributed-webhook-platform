// Package kindenv manages only the dedicated local kind environment.
package kindenv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const cluster = "webhook-platform"
const namespace = "webhook-platform"
const overlay = "deployments/kubernetes/overlays/kind"
const testsOverlay = "deployments/kubernetes/tests"
const apiURL = "http://localhost:18080"

type environment struct {
	kubeconfig string
	out        io.Writer
}
type object map[string]any

func Main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kind environment:", err)
		os.Exit(1)
	}
}
func run() error {
	if runtime.GOOS != "linux" {
		return errors.New("run this command inside WSL/Linux")
	}
	args := os.Args[1:]
	if len(args) == 0 {
		return errors.New("usage: kind up|status|render|validate|scale-workers N|down --delete-data")
	}
	if _, err := os.Stat("go.mod"); err != nil {
		return errors.New("run from the project root")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	e := &environment{kubeconfig: filepath.Join(home, ".kube", "webhook-platform-kind.config"), out: os.Stdout}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Minute)
	defer cancel()
	for _, tool := range []string{"kubectl", "kind", "docker"} {
		if _, err := exec.LookPath(tool); err != nil {
			return fmt.Errorf("%s missing in WSL PATH; see README", tool)
		}
	}
	switch args[0] {
	case "render":
		raw, err := e.command(ctx, nil, false, "kubectl", "kustomize", overlay)
		if err != nil {
			return err
		}
		_, err = e.out.Write(raw)
		return err
	case "up":
		return e.up(ctx)
	case "status":
		_, err := e.kube(ctx, nil, true, "get", "pods,services,pvc,jobs", "-o", "wide")
		return err
	case "validate":
		return e.validate(ctx)
	case "scale-workers":
		if len(args) != 2 {
			return errors.New("scale-workers requires a replica count")
		}
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 1 || n > 16 {
			return errors.New("replicas must be 1..16")
		}
		return e.scale(ctx, n)
	case "down":
		if len(args) != 2 || args[1] != "--delete-data" {
			return errors.New("down destroys cluster PVC data; explicitly pass --delete-data")
		}
		_, err := e.command(ctx, nil, true, "kind", "delete", "cluster", "--name", cluster, "--kubeconfig", e.kubeconfig)
		return err
	default:
		return errors.New("unknown kind command")
	}
}
func (e *environment) command(ctx context.Context, input []byte, visible bool, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), "KIND_EXPERIMENTAL_PROVIDER=docker")
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	cmd.Stderr = e.out
	if visible {
		cmd.Stdout = e.out
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("%s failed: %w", name, err)
		}
		return nil, nil
	}
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s failed: %w", name, err)
	}
	return out, nil
}
func (e *environment) kube(ctx context.Context, input []byte, visible bool, args ...string) ([]byte, error) {
	fixed := []string{"--kubeconfig", e.kubeconfig, "--context", "kind-" + cluster, "--namespace", namespace, "--request-timeout=30s"}
	return e.command(ctx, input, visible, "kubectl", append(fixed, args...)...)
}
func objects(raw []byte) ([]object, error) {
	var out []object
	decoder := json.NewDecoder(bytes.NewReader(raw))
	for {
		var root object
		if err := decoder.Decode(&root); err != nil {
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			return nil, errors.New("invalid kubectl JSON")
		}
		kind, _ := root["kind"].(string)
		if !strings.HasSuffix(kind, "List") {
			out = append(out, root)
			continue
		}
		entries, ok := root["items"].([]any)
		if !ok {
			return nil, errors.New("invalid Kubernetes List")
		}
		for _, entry := range entries {
			m, ok := entry.(map[string]any)
			if !ok {
				return nil, errors.New("invalid Kubernetes resource")
			}
			out = append(out, object(m))
		}
	}
}
func (e *environment) render(ctx context.Context, path string) ([]object, error) {
	raw, err := e.kube(ctx, nil, false, "create", "--dry-run=client", "--validate=false", "-k", path, "-o", "json")
	if err != nil {
		return nil, err
	}
	return objects(raw)
}
func (e *environment) apply(ctx context.Context, items []object) error {
	if len(items) == 0 {
		return nil
	}
	raw, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
	if err != nil {
		return err
	}
	_, err = e.kube(ctx, raw, true, "apply", "-f", "-")
	return err
}
func metadata(o object) map[string]any { m, _ := o["metadata"].(map[string]any); return m }
func stage(o object) string {
	labels, _ := metadata(o)["labels"].(map[string]any)
	s, _ := labels["webhook.platform/stage"].(string)
	return s
}
func selectStage(items []object, name string) []object {
	var out []object
	for _, item := range items {
		if stage(item) == name {
			out = append(out, item)
		}
	}
	return out
}
func setImage(o object, image string) {
	spec, _ := o["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	pod, _ := template["spec"].(map[string]any)
	containers, _ := pod["containers"].([]any)
	for _, entry := range containers {
		container, _ := entry.(map[string]any)
		if current, _ := container["image"].(string); strings.HasPrefix(current, "webhook-platform:") || strings.HasPrefix(current, "webhook-platform-tests:") {
			container["image"] = image
		}
	}
}
func (e *environment) waitRollout(ctx context.Context, resource string) error {
	wait, cancel := context.WithTimeout(ctx, 250*time.Second)
	defer cancel()
	_, err := e.kube(wait, nil, true, "--request-timeout=0", "rollout", "status", resource, "--timeout=240s")
	return err
}
func (e *environment) waitJob(ctx context.Context, name string) error {
	wait, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	for {
		raw, err := e.kube(wait, nil, false, "get", "job", name, "-o", "json")
		if err != nil {
			return err
		}
		var job struct {
			Status struct {
				Conditions []struct{ Type, Status string }
			}
		}
		if err = json.Unmarshal(raw, &job); err != nil {
			return err
		}
		for _, condition := range job.Status.Conditions {
			if condition.Status == "True" && (condition.Type == "Complete" || condition.Type == "Failed") {
				if _, err := e.kube(ctx, nil, true, "logs", "job/"+name, "--all-containers=true"); err != nil {
					return err
				}
				if condition.Type == "Failed" {
					return fmt.Errorf("job %s failed", name)
				}
				return nil
			}
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-wait.Done():
			timer.Stop()
			return fmt.Errorf("job %s: %w", name, wait.Err())
		case <-timer.C:
		}
	}
}
func (e *environment) scale(ctx context.Context, n int) error {
	if _, err := e.kube(ctx, nil, true, "scale", "deployment/worker", "--replicas="+strconv.Itoa(n)); err != nil {
		return err
	}
	return e.waitRollout(ctx, "deployment/worker")
}
