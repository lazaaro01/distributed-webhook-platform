package kindenv

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/local/distributed-webhook-platform/internal/security"
)

// readEnv reads assignments without executing shell expressions.
func readEnv(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New(".env required; run sh scripts/generate-secrets.sh first")
	}
	defer file.Close()
	values := map[string]string{}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			return nil, errors.New("invalid .env assignment")
		}
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if len(value) >= 2 && ((value[0] == '\'' && value[len(value)-1] == '\'') || (value[0] == '"' && value[len(value)-1] == '"')) {
			value = value[1 : len(value)-1]
		}
		if strings.ContainsAny(value, "\x00\r\n") {
			return nil, errors.New("invalid .env value")
		}
		values[key] = value
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	decoded, err := base64.StdEncoding.DecodeString(values["ENCRYPTION_KEY"])
	if err != nil || len(decoded) != 32 {
		return nil, errors.New("ENCRYPTION_KEY must encode 32 bytes")
	}
	if len(values["ADMIN_TOKEN"]) < 32 {
		return nil, errors.New("ADMIN_TOKEN must contain at least 32 characters")
	}
	return values, nil
}
func (e *environment) secret(ctx context.Context, name string) (map[string]string, error) {
	raw, err := e.kube(ctx, nil, false, "get", "secret", name, "--ignore-not-found", "-o", "json")
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil, nil
	}
	var value struct{ Data map[string][]byte }
	if err = json.Unmarshal(raw, &value); err != nil {
		return nil, errors.New("invalid Secret response")
	}
	out := map[string]string{}
	for key, v := range value.Data {
		out[key] = string(v)
	}
	return out, nil
}
func (e *environment) ensureSecret(ctx context.Context, name, pvc string, expected map[string]string, generate func() (map[string]string, error)) error {
	current, err := e.secret(ctx, name)
	if err != nil {
		return err
	}
	if current != nil {
		for key, value := range expected {
			if current[key] != value {
				return fmt.Errorf("%s differs from configuration; refusing to overwrite credentials; restore original .env or rotate deliberately", name)
			}
		}
		if name == "webhook-database" && (current["DATABASE_URL"] == "" || current["POSTGRES_PASSWORD"] == "") {
			return errors.New("incomplete database Secret; restore original credentials")
		}
		if name == "webhook-broker" && (current["RABBITMQ_URL"] == "" || current["RABBITMQ_DEFAULT_PASS"] == "" || current["RABBITMQ_ERLANG_COOKIE"] == "") {
			return errors.New("incomplete broker Secret; restore original credentials")
		}
		return nil
	}
	if pvc != "" {
		raw, err := e.kube(ctx, nil, false, "get", "pvc", pvc, "--ignore-not-found", "-o", "name")
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(raw)) != "" {
			return fmt.Errorf("%s missing while %s exists; restore the original Secret instead of regenerating credentials", name, pvc)
		}
	}
	values := expected
	if generate != nil {
		values, err = generate()
		if err != nil {
			return err
		}
	}
	secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": name, "namespace": namespace, "labels": map[string]string{"app.kubernetes.io/part-of": cluster}}, "type": "Opaque", "stringData": values}
	raw, err := json.Marshal(secret)
	if err != nil {
		return err
	}
	_, err = e.kube(ctx, raw, true, "create", "-f", "-")
	return err
}
func (e *environment) secrets(ctx context.Context, values map[string]string) error {
	if err := e.ensureSecret(ctx, "webhook-admin", "", map[string]string{"ADMIN_TOKEN": values["ADMIN_TOKEN"]}, nil); err != nil {
		return err
	}
	if err := e.ensureSecret(ctx, "webhook-encryption", "", map[string]string{"ENCRYPTION_KEY": values["ENCRYPTION_KEY"]}, nil); err != nil {
		return err
	}
	if err := e.ensureSecret(ctx, "webhook-database", "data-postgres-0", map[string]string{"POSTGRES_USER": "webhook", "POSTGRES_DB": "webhook"}, func() (map[string]string, error) {
		password, err := security.Token()
		if err != nil {
			return nil, err
		}
		u := url.URL{Scheme: "postgres", User: url.UserPassword("webhook", password), Host: "postgres:5432", Path: "/webhook", RawQuery: "sslmode=disable"}
		return map[string]string{"POSTGRES_USER": "webhook", "POSTGRES_DB": "webhook", "POSTGRES_PASSWORD": password, "DATABASE_URL": u.String()}, nil
	}); err != nil {
		return err
	}
	return e.ensureSecret(ctx, "webhook-broker", "data-rabbitmq-0", map[string]string{"RABBITMQ_DEFAULT_USER": "webhook"}, func() (map[string]string, error) {
		password, err := security.Token()
		if err != nil {
			return nil, err
		}
		cookie, err := security.Token()
		if err != nil {
			return nil, err
		}
		u := url.URL{Scheme: "amqp", User: url.UserPassword("webhook", password), Host: "rabbitmq:5672", Path: "/"}
		return map[string]string{"RABBITMQ_DEFAULT_USER": "webhook", "RABBITMQ_DEFAULT_PASS": password, "RABBITMQ_ERLANG_COOKIE": cookie, "RABBITMQ_URL": u.String()}, nil
	})
}
