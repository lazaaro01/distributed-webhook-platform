package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/local/distributed-webhook-platform/internal/domain"
)

type Store struct{ Pool *pgxpool.Pool }

func normalize(err error) error {
	var pgerr *pgconn.PgError
	if errors.As(err, &pgerr) && (pgerr.Code == "22P05" || pgerr.Code == "22003" || pgerr.Code == "22P02") {
		return domain.ErrInvalidPayload
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	return err
}
func (s *Store) CreateOrganization(ctx context.Context, name, keyName string, hash []byte) (domain.Organization, domain.APIKey, error) {
	var o domain.Organization
	var k domain.APIKey
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return o, k, err
	}
	defer tx.Rollback(ctx)
	err = tx.QueryRow(ctx, `INSERT INTO organizations(name) VALUES($1) RETURNING id::text,name,created_at,updated_at`, name).Scan(&o.ID, &o.Name, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		return o, k, err
	}
	err = tx.QueryRow(ctx, `INSERT INTO api_keys(organization_id,name,key_hash) VALUES($1,$2,$3) RETURNING id::text,name,created_at,last_used_at,revoked_at`, o.ID, keyName, hash).Scan(&k.ID, &k.Name, &k.CreatedAt, &k.LastUsedAt, &k.RevokedAt)
	if err != nil {
		return o, k, err
	}
	return o, k, tx.Commit(ctx)
}
func (s *Store) Authenticate(ctx context.Context, hash []byte) (string, error) {
	var org string
	err := s.Pool.QueryRow(ctx, `UPDATE api_keys SET last_used_at=now() WHERE key_hash=$1 AND revoked_at IS NULL RETURNING organization_id::text`, hash).Scan(&org)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.ErrUnauthorized
	}
	return org, err
}
func (s *Store) Organization(ctx context.Context, org string) (domain.Organization, error) {
	var o domain.Organization
	err := s.Pool.QueryRow(ctx, `SELECT id::text,name,created_at,updated_at FROM organizations WHERE id=$1`, org).Scan(&o.ID, &o.Name, &o.CreatedAt, &o.UpdatedAt)
	return o, normalize(err)
}
func (s *Store) CreateKey(ctx context.Context, org, name string, hash []byte) (domain.APIKey, error) {
	var k domain.APIKey
	err := s.Pool.QueryRow(ctx, `INSERT INTO api_keys(organization_id,name,key_hash) VALUES($1,$2,$3) RETURNING id::text,name,created_at,last_used_at,revoked_at`, org, name, hash).Scan(&k.ID, &k.Name, &k.CreatedAt, &k.LastUsedAt, &k.RevokedAt)
	return k, err
}
func (s *Store) Keys(ctx context.Context, org string, p domain.Page) ([]domain.APIKey, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id::text,name,created_at,last_used_at,revoked_at FROM api_keys WHERE organization_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id)<($2,$3::uuid)) ORDER BY created_at DESC,id DESC LIMIT $4`, org, pageTime(p), pageID(p), p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.APIKey{}
	for rows.Next() {
		var k domain.APIKey
		if err := rows.Scan(&k.ID, &k.Name, &k.CreatedAt, &k.LastUsedAt, &k.RevokedAt); err != nil {
			return nil, err
		}
		result = append(result, k)
	}
	return result, rows.Err()
}
func (s *Store) RevokeKey(ctx context.Context, org, id string) error {
	r, err := s.Pool.Exec(ctx, `UPDATE api_keys SET revoked_at=COALESCE(revoked_at,now()) WHERE organization_id=$1 AND id=$2`, org, id)
	if err == nil && r.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return err
}
func (s *Store) CreateEndpoint(ctx context.Context, org string, e domain.Endpoint, secret []byte) (domain.Endpoint, error) {
	err := s.Pool.QueryRow(ctx, `INSERT INTO endpoints(organization_id,url,description,enabled,secret_encrypted) VALUES($1,$2,$3,$4,$5) RETURNING id::text,created_at,updated_at`, org, e.URL, e.Description, e.Enabled, secret).Scan(&e.ID, &e.CreatedAt, &e.UpdatedAt)
	return e, err
}
func scanEndpoint(row pgx.Row) (domain.Endpoint, error) {
	var e domain.Endpoint
	err := row.Scan(&e.ID, &e.URL, &e.Description, &e.Enabled, &e.CreatedAt, &e.UpdatedAt)
	return e, normalize(err)
}
func (s *Store) Endpoint(ctx context.Context, org, id string) (domain.Endpoint, error) {
	return scanEndpoint(s.Pool.QueryRow(ctx, `SELECT id::text,url,description,enabled,created_at,updated_at FROM endpoints WHERE organization_id=$1 AND id=$2 AND deleted_at IS NULL`, org, id))
}
func (s *Store) Endpoints(ctx context.Context, org string, p domain.Page) ([]domain.Endpoint, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id::text,url,description,enabled,created_at,updated_at FROM endpoints WHERE organization_id=$1 AND deleted_at IS NULL AND ($2::timestamptz IS NULL OR (created_at,id)<($2,$3::uuid)) ORDER BY created_at DESC,id DESC LIMIT $4`, org, pageTime(p), pageID(p), p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.Endpoint{}
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}
func (s *Store) UpdateEndpoint(ctx context.Context, org, id string, url, description *string, enabled *bool) (domain.Endpoint, error) {
	return scanEndpoint(s.Pool.QueryRow(ctx, `UPDATE endpoints SET url=COALESCE($3,url),description=COALESCE($4,description),enabled=COALESCE($5,enabled),updated_at=now() WHERE organization_id=$1 AND id=$2 AND deleted_at IS NULL RETURNING id::text,url,description,enabled,created_at,updated_at`, org, id, url, description, enabled))
}
func (s *Store) DeleteEndpoint(ctx context.Context, org, id string) error {
	r, err := s.Pool.Exec(ctx, `UPDATE endpoints SET deleted_at=now(),enabled=false,updated_at=now() WHERE organization_id=$1 AND id=$2 AND deleted_at IS NULL`, org, id)
	if err == nil && r.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return err
}
func (s *Store) SetSubscriptions(ctx context.Context, org, id string, types []string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var locked string
	err = tx.QueryRow(ctx, `SELECT id::text FROM endpoints WHERE organization_id=$1 AND id=$2 AND deleted_at IS NULL FOR UPDATE`, org, id).Scan(&locked)
	if err != nil {
		return normalize(err)
	}
	if _, err = tx.Exec(ctx, `DELETE FROM endpoint_subscriptions WHERE organization_id=$1 AND endpoint_id=$2`, org, id); err != nil {
		return err
	}
	for _, t := range types {
		if _, err = tx.Exec(ctx, `INSERT INTO endpoint_subscriptions(organization_id,endpoint_id,event_type) VALUES($1,$2,$3)`, org, id, t); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
func (s *Store) Subscriptions(ctx context.Context, org, id string) ([]string, error) {
	// One statement keeps existence and subscriptions in the same snapshot.
	var types []string
	err := s.Pool.QueryRow(ctx, `SELECT ARRAY(SELECT event_type FROM endpoint_subscriptions s WHERE s.organization_id=e.organization_id AND s.endpoint_id=e.id ORDER BY event_type) FROM endpoints e WHERE organization_id=$1 AND id=$2 AND deleted_at IS NULL`, org, id).Scan(&types)
	return types, normalize(err)
}
func (s *Store) Ingest(ctx context.Context, org string, e domain.Event) (string, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	var id string
	err = tx.QueryRow(ctx, `INSERT INTO events(organization_id,event_type,payload,idempotency_key) VALUES($1,$2,$3,$4) ON CONFLICT(organization_id,idempotency_key) DO NOTHING RETURNING id::text`, org, e.EventType, []byte(e.Payload), e.IdempotencyKey).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		var equal bool
		err = tx.QueryRow(ctx, `SELECT id::text,event_type=$3 AND convert_from(payload,'UTF8')::jsonb=$4::jsonb FROM events WHERE organization_id=$1 AND idempotency_key=$2`, org, e.IdempotencyKey, e.EventType, string(e.Payload)).Scan(&id, &equal)
		if err != nil {
			return "", normalize(err)
		}
		if !equal {
			return "", domain.ErrConflict
		}
		return id, tx.Commit(ctx)
	}
	if err != nil {
		return "", normalize(err)
	}
	_, err = tx.Exec(ctx, `WITH created AS (
 INSERT INTO deliveries(organization_id,event_id,endpoint_id)
 SELECT e.organization_id,$2,e.id FROM endpoints e JOIN endpoint_subscriptions s ON s.organization_id=e.organization_id AND s.endpoint_id=e.id
 WHERE e.organization_id=$1 AND e.enabled AND e.deleted_at IS NULL AND s.event_type=$3 RETURNING id,organization_id
 ) INSERT INTO outbox_messages(organization_id,delivery_id) SELECT organization_id,id FROM created`, org, id, e.EventType)
	if err != nil {
		return "", err
	}
	return id, tx.Commit(ctx)
}
func scanEvent(row pgx.Row) (domain.Event, error) {
	var e domain.Event
	var payload []byte
	err := row.Scan(&e.ID, &e.EventType, &payload, &e.IdempotencyKey, &e.CreatedAt)
	e.Payload = payload
	return e, normalize(err)
}
func (s *Store) Event(ctx context.Context, org, id string) (domain.Event, error) {
	return scanEvent(s.Pool.QueryRow(ctx, `SELECT id::text,event_type,payload,idempotency_key,created_at FROM events WHERE organization_id=$1 AND id=$2`, org, id))
}
func pageTime(p domain.Page) any {
	if p.BeforeTime.IsZero() {
		return nil
	}
	return p.BeforeTime
}
func pageID(p domain.Page) any {
	if p.BeforeID == "" {
		return nil
	}
	return p.BeforeID
}
func (s *Store) Events(ctx context.Context, org string, p domain.Page) ([]domain.Event, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id::text,event_type,payload,idempotency_key,created_at FROM events WHERE organization_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id)<($2,$3::uuid)) AND ($4='' OR event_type=$4) AND ($5::timestamptz IS NULL OR created_at>=$5) AND ($6::timestamptz IS NULL OR created_at<$6) ORDER BY created_at DESC,id DESC LIMIT $7`, org, pageTime(p), pageID(p), p.EventType, p.From, p.Until, p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.Event{}
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}
