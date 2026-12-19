package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/local/distributed-webhook-platform/internal/domain"
)

const deliveryColumns = `d.id::text,d.event_id::text,d.endpoint_id::text,d.status,d.attempts,d.max_attempts,d.next_attempt_at,d.last_response_status,d.last_error,d.replay_of::text,d.dead_letter_at,d.created_at,d.updated_at`

func scanDelivery(row pgx.Row) (domain.Delivery, error) {
	var d domain.Delivery
	err := row.Scan(&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.Attempts, &d.MaxAttempts, &d.NextAttemptAt, &d.LastResponseStatus, &d.LastError, &d.ReplayOf, &d.DeadLetterAt, &d.CreatedAt, &d.UpdatedAt)
	return d, normalize(err)
}
func (s *Store) Delivery(ctx context.Context, org, id string) (domain.Delivery, error) {
	return scanDelivery(s.Pool.QueryRow(ctx, `SELECT `+deliveryColumns+` FROM deliveries d WHERE d.organization_id=$1 AND d.id=$2`, org, id))
}
func (s *Store) Deliveries(ctx context.Context, org string, p domain.Page) ([]domain.Delivery, error) {
	var endpoint any
	if p.EndpointID != "" {
		endpoint = p.EndpointID
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+deliveryColumns+` FROM deliveries d JOIN events e ON e.organization_id=d.organization_id AND e.id=d.event_id
 WHERE d.organization_id=$1 AND ($2::timestamptz IS NULL OR (d.created_at,d.id)<($2,$3::uuid)) AND ($4='' OR d.status=$4) AND ($5::uuid IS NULL OR d.endpoint_id=$5) AND ($6='' OR e.event_type=$6) AND ($7::timestamptz IS NULL OR d.created_at>=$7) AND ($8::timestamptz IS NULL OR d.created_at<$8) ORDER BY d.created_at DESC,d.id DESC LIMIT $9`, org, pageTime(p), pageID(p), p.Status, endpoint, p.EventType, p.From, p.Until, p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []domain.Delivery{}
	for rows.Next() {
		item, err := scanDelivery(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
func (s *Store) Attempts(ctx context.Context, org, id string, p domain.Page) ([]domain.DeliveryAttempt, error) {
	if _, err := s.Delivery(ctx, org, id); err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `SELECT id::text,delivery_id::text,attempt_number,response_status,duration_ms,error_message,attempted_at FROM delivery_attempts WHERE organization_id=$1 AND delivery_id=$2 AND ($3::timestamptz IS NULL OR (attempted_at,id)<($3,$4::uuid)) AND ($5::timestamptz IS NULL OR attempted_at>=$5) AND ($6::timestamptz IS NULL OR attempted_at<$6) ORDER BY attempted_at DESC,id DESC LIMIT $7`, org, id, pageTime(p), pageID(p), p.From, p.Until, p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []domain.DeliveryAttempt{}
	for rows.Next() {
		var item domain.DeliveryAttempt
		if err := rows.Scan(&item.ID, &item.DeliveryID, &item.AttemptNumber, &item.ResponseStatus, &item.DurationMS, &item.ErrorMessage, &item.AttemptedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
func (s *Store) Replay(ctx context.Context, org, id, key string) (domain.Replay, error) {
	replay := domain.Replay{OriginalDeliveryID: id, Status: "accepted"}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return replay, err
	}
	defer tx.Rollback(ctx)
	var status, endpoint string
	if err = tx.QueryRow(ctx, `SELECT status,endpoint_id::text FROM deliveries WHERE organization_id=$1 AND id=$2 FOR UPDATE`, org, id).Scan(&status, &endpoint); err != nil {
		return replay, normalize(err)
	}
	if status != "failed" && status != "dead_letter" {
		return replay, domain.ErrReplayNotAllowed
	}
	if key != "" {
		err = tx.QueryRow(ctx, `SELECT new_delivery_id::text FROM delivery_replays WHERE organization_id=$1 AND original_delivery_id=$2 AND idempotency_key=$3`, org, id, key).Scan(&replay.DeliveryID)
		if err == nil {
			return replay, tx.Commit(ctx)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return replay, err
		}
	}
	var enabled bool
	if err = tx.QueryRow(ctx, `SELECT enabled AND deleted_at IS NULL FROM endpoints WHERE organization_id=$1 AND id=$2 FOR SHARE`, org, endpoint).Scan(&enabled); err != nil {
		return replay, err
	}
	if !enabled {
		return replay, domain.ErrEndpointInactive
	}
	err = tx.QueryRow(ctx, `INSERT INTO deliveries(organization_id,event_id,endpoint_id,replay_of,max_attempts,retry_initial_ms,retry_max_ms,retry_multiplier) SELECT organization_id,event_id,endpoint_id,id,max_attempts,retry_initial_ms,retry_max_ms,retry_multiplier FROM deliveries WHERE organization_id=$1 AND id=$2 RETURNING id::text`, org, id).Scan(&replay.DeliveryID)
	if err != nil {
		return replay, err
	}
	var optional any
	if key != "" {
		optional = key
	}
	if _, err = tx.Exec(ctx, `INSERT INTO delivery_replays(organization_id,original_delivery_id,new_delivery_id,idempotency_key) VALUES($1,$2,$3,$4)`, org, id, replay.DeliveryID, optional); err != nil {
		return replay, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO outbox_messages(organization_id,delivery_id) VALUES($1,$2)`, org, replay.DeliveryID); err != nil {
		return replay, err
	}
	return replay, tx.Commit(ctx)
}
