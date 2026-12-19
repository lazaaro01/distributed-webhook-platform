package application

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/security"
)

// Repository is the persistence boundary consumed by the application.
type Repository interface {
	CreateOrganization(context.Context, string, string, []byte) (domain.Organization, domain.APIKey, error)
	Authenticate(context.Context, []byte) (string, error)
	Organization(context.Context, string) (domain.Organization, error)
	CreateKey(context.Context, string, string, []byte) (domain.APIKey, error)
	Keys(context.Context, string, domain.Page) ([]domain.APIKey, error)
	RevokeKey(context.Context, string, string) error
	CreateEndpoint(context.Context, string, domain.Endpoint, []byte) (domain.Endpoint, error)
	Endpoint(context.Context, string, string) (domain.Endpoint, error)
	Endpoints(context.Context, string, domain.Page) ([]domain.Endpoint, error)
	UpdateEndpoint(context.Context, string, string, *string, *string, *bool) (domain.Endpoint, error)
	DeleteEndpoint(context.Context, string, string) error
	SetSubscriptions(context.Context, string, string, []string) error
	Subscriptions(context.Context, string, string) ([]string, error)
	Ingest(context.Context, string, domain.Event) (string, error)
	Event(context.Context, string, string) (domain.Event, error)
	Events(context.Context, string, domain.Page) ([]domain.Event, error)
	Delivery(context.Context, string, string) (domain.Delivery, error)
	Deliveries(context.Context, string, domain.Page) ([]domain.Delivery, error)
	Attempts(context.Context, string, string, domain.Page) ([]domain.DeliveryAttempt, error)
	Replay(context.Context, string, string, string) (domain.Replay, error)
}
type Service struct {
	Repo  Repository
	Vault *security.Vault
	URLs  security.URLValidator
}
type ValidationError struct{ Message string }

func (e ValidationError) Error() string { return e.Message }
func invalid(s string) error            { return ValidationError{s} }
func Name(s string) error {
	if strings.TrimSpace(s) == "" || len(s) > 200 || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return invalid("name must contain 1..200 bytes")
	}
	return nil
}

var eventType = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,199}$`)

func (s *Service) CreateOrganization(ctx context.Context, name string) (domain.Organization, domain.APIKey, string, error) {
	if err := Name(name); err != nil {
		return domain.Organization{}, domain.APIKey{}, "", err
	}
	token, err := security.Token()
	if err != nil {
		return domain.Organization{}, domain.APIKey{}, "", err
	}
	o, k, err := s.Repo.CreateOrganization(ctx, name, "initial", security.Hash(token))
	return o, k, token, err
}
func (s *Service) CreateKey(ctx context.Context, org, name string) (domain.APIKey, string, error) {
	if err := Name(name); err != nil {
		return domain.APIKey{}, "", err
	}
	token, err := security.Token()
	if err != nil {
		return domain.APIKey{}, "", err
	}
	k, err := s.Repo.CreateKey(ctx, org, name, security.Hash(token))
	return k, token, err
}
func (s *Service) Authenticate(ctx context.Context, key string) (string, error) {
	if len(key) != 43 {
		return "", domain.ErrUnauthorized
	}
	return s.Repo.Authenticate(ctx, security.Hash(key))
}
func (s *Service) CreateEndpoint(ctx context.Context, org string, e domain.Endpoint) (domain.Endpoint, string, error) {
	if len(e.Description) > 2000 || strings.ContainsRune(e.Description, 0) {
		return e, "", invalid("description too long or invalid")
	}
	if err := s.URLs.Validate(ctx, e.URL); err != nil {
		return e, "", invalid(err.Error())
	}
	secret, err := security.Token()
	if err != nil {
		return e, "", err
	}
	encrypted, err := s.Vault.Encrypt(secret, org)
	if err != nil {
		return e, "", err
	}
	e, err = s.Repo.CreateEndpoint(ctx, org, e, encrypted)
	return e, secret, err
}
func (s *Service) UpdateEndpoint(ctx context.Context, org, id string, url, description *string, enabled *bool) (domain.Endpoint, error) {
	if url != nil {
		if err := s.URLs.Validate(ctx, *url); err != nil {
			return domain.Endpoint{}, invalid(err.Error())
		}
	}
	if description != nil && (len(*description) > 2000 || strings.ContainsRune(*description, 0)) {
		return domain.Endpoint{}, invalid("description too long or invalid")
	}
	return s.Repo.UpdateEndpoint(ctx, org, id, url, description, enabled)
}
func (s *Service) SetSubscriptions(ctx context.Context, org, id string, types []string) error {
	if len(types) > 100 {
		return invalid("at most 100 subscriptions")
	}
	seen := map[string]bool{}
	for _, t := range types {
		if !eventType.MatchString(t) || seen[t] {
			return invalid("invalid or duplicate event_type")
		}
		seen[t] = true
	}
	return s.Repo.SetSubscriptions(ctx, org, id, types)
}
func ValidateEvent(e domain.Event) error {
	if !eventType.MatchString(e.EventType) {
		return invalid("invalid event_type")
	}
	if len(e.IdempotencyKey) == 0 || len(e.IdempotencyKey) > 200 || strings.TrimSpace(e.IdempotencyKey) == "" || strings.ContainsRune(e.IdempotencyKey, 0) {
		return invalid("idempotency_key must contain 1..200 bytes")
	}
	if len(e.Payload) == 0 || len(e.Payload) > 65536 || !utf8.Valid(e.Payload) || !json.Valid(e.Payload) {
		return invalid("payload must be valid JSON of at most 65536 bytes")
	}
	// PostgreSQL JSONB rejects NUL and unpaired surrogate escapes. Reject them at the boundary.
	var value any
	d := json.NewDecoder(strings.NewReader(string(e.Payload)))
	d.UseNumber()
	if err := d.Decode(&value); err != nil {
		return invalid("invalid JSON payload")
	}
	if err := noNUL(value); err != nil {
		return invalid(err.Error())
	}
	return nil
}
func noNUL(v any) error {
	switch x := v.(type) {
	case string:
		if strings.ContainsRune(x, 0) {
			return errors.New("payload cannot contain NUL")
		}
	case []any:
		for _, v := range x {
			if err := noNUL(v); err != nil {
				return err
			}
		}
	case map[string]any:
		for k, v := range x {
			if strings.ContainsRune(k, 0) {
				return errors.New("payload cannot contain NUL")
			}
			if err := noNUL(v); err != nil {
				return err
			}
		}
	}
	return nil
}
func (s *Service) Ingest(ctx context.Context, org string, e domain.Event) (string, error) {
	if err := ValidateEvent(e); err != nil {
		return "", err
	}
	return s.Repo.Ingest(ctx, org, e)
}
