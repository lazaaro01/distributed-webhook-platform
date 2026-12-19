package domain

import (
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound         = errors.New("resource not found")
	ErrUnauthorized     = errors.New("invalid or revoked API key")
	ErrConflict         = errors.New("idempotency key already used with different content")
	ErrInvalidPayload   = errors.New("payload cannot be represented as PostgreSQL JSONB")
	ErrReplayNotAllowed = errors.New("only failed or dead_letter deliveries can be replayed")
	ErrEndpointInactive = errors.New("replay requires an active endpoint")
)

type Organization struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
type APIKey struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at"`
	RevokedAt  *time.Time `json:"revoked_at"`
}
type Endpoint struct {
	ID          string    `json:"id"`
	URL         string    `json:"url"`
	Description string    `json:"description"`
	Enabled     bool      `json:"enabled"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type Event struct {
	ID             string          `json:"id"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	CreatedAt      time.Time       `json:"created_at"`
}
type Page struct {
	BeforeTime time.Time
	BeforeID   string
	Limit      int
	EventType  string
	Status     string
	EndpointID string
	From       *time.Time
	Until      *time.Time
}
