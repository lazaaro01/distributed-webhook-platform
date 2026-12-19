package postgres

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/local/distributed-webhook-platform/internal/domain"
)

// PublishOne holds a row lock through the routed confirm; failures leave it recoverable.
func (s *Store) PublishOne(ctx context.Context, publish func(context.Context, domain.OutboxMessage) error) (bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var m domain.OutboxMessage
	err = tx.QueryRow(ctx, `SELECT id::text,delivery_id::text,kind FROM outbox_messages WHERE published_at IS NULL AND available_at<=now() ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&m.ID, &m.DeliveryID, &m.Kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = publish(ctx, m); err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbox_messages SET published_at=now() WHERE id=$1`, m.ID); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func enqueueOutcome(ctx context.Context, tx pgx.Tx, org, id string, out domain.DeliveryOutcome) error {
	switch out.Status {
	case "retrying":
		_, err := tx.Exec(ctx, `INSERT INTO outbox_messages(organization_id,delivery_id,kind,available_at) VALUES($1,$2,'delivery',now()+$3::bigint*interval '1 millisecond')`, org, id, out.Delay.Milliseconds())
		return err
	case "dead_letter":
		_, err := tx.Exec(ctx, `INSERT INTO outbox_messages(organization_id,delivery_id,kind) VALUES($1,$2,'dead_letter') ON CONFLICT(delivery_id) WHERE kind='dead_letter' DO NOTHING`, org, id)
		return err
	}
	return nil
}

// Claim snapshots policy and atomically acquires execution rights. Early duplicates do nothing.
func (s *Store) Claim(ctx context.Context, id string, lease time.Duration, defaults domain.RetryPolicy) (domain.DeliveryTask, bool, error) {
	var task domain.DeliveryTask
	if !defaults.Valid() {
		return task, false, errors.New("invalid retry policy")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return task, false, err
	}
	defer tx.Rollback(ctx)
	var status string
	var attempts int
	var due bool
	var initial, maximum int64
	err = tx.QueryRow(ctx, `SELECT status,attempts,next_attempt_at<=now(),COALESCE(max_attempts,$2),COALESCE(retry_initial_ms,$3),COALESCE(retry_max_ms,$4),COALESCE(retry_multiplier,$5)
 FROM deliveries WHERE id=$1 FOR UPDATE`, id, defaults.MaxAttempts, defaults.Initial.Milliseconds(), defaults.Max.Milliseconds(), defaults.Multiplier).Scan(&status, &attempts, &due, &task.Policy.MaxAttempts, &initial, &maximum, &task.Policy.Multiplier)
	if errors.Is(err, pgx.ErrNoRows) {
		return task, false, nil
	}
	if err != nil {
		return task, false, err
	}
	if (status != "pending" && status != "retrying") || !due {
		return task, false, tx.Commit(ctx)
	}
	task.Policy.Initial = time.Duration(initial) * time.Millisecond
	task.Policy.Max = time.Duration(maximum) * time.Millisecond
	if _, err = tx.Exec(ctx, `UPDATE deliveries SET max_attempts=$2,retry_initial_ms=$3,retry_max_ms=$4,retry_multiplier=$5 WHERE id=$1`, id, task.Policy.MaxAttempts, initial, maximum, task.Policy.Multiplier); err != nil {
		return task, false, err
	}
	if attempts >= task.Policy.MaxAttempts {
		var org string
		err = tx.QueryRow(ctx, `UPDATE deliveries SET status='dead_letter',last_error='claim_limit_exceeded',dead_letter_at=now(),lease_until=NULL,lease_token=NULL,updated_at=now() WHERE id=$1 RETURNING organization_id::text`, id).Scan(&org)
		if err != nil {
			return task, false, err
		}
		if err = enqueueOutcome(ctx, tx, org, id, domain.DeliveryOutcome{Status: "dead_letter"}); err != nil {
			return task, false, err
		}
		return task, false, tx.Commit(ctx)
	}
	err = tx.QueryRow(ctx, `UPDATE deliveries SET status='processing',attempts=attempts+1,lease_token=gen_random_uuid(),lease_until=now()+$2::bigint*interval '1 millisecond',updated_at=now()
 WHERE id=$1 RETURNING id::text,organization_id::text,event_id::text,endpoint_id::text,lease_token::text,attempts`, id, lease.Milliseconds()).Scan(&task.ID, &task.OrganizationID, &task.EventID, &task.EndpointID, &task.Token, &task.Attempt)
	if err != nil {
		return task, false, err
	}
	err = tx.QueryRow(ctx, `SELECT e.url,e.secret_encrypted,(e.enabled AND e.deleted_at IS NULL),v.payload FROM endpoints e JOIN events v ON v.organization_id=e.organization_id WHERE e.organization_id=$1 AND e.id=$2 AND v.id=$3`, task.OrganizationID, task.EndpointID, task.EventID).Scan(&task.URL, &task.SecretEncrypted, &task.Enabled, &task.Payload)
	if err != nil {
		return task, false, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO delivery_attempts(organization_id,delivery_id,attempt_number,error_message) VALUES($1,$2,$3,'processing')`, task.OrganizationID, task.ID, task.Attempt); err != nil {
		return task, false, err
	}
	err = tx.Commit(ctx)
	return task, err == nil, err
}

// Finish commits result, next schedule or dead-letter notification before ACK.
func (s *Store) Finish(ctx context.Context, task domain.DeliveryTask, out domain.DeliveryOutcome) error {
	if out.Status != "succeeded" && out.Status != "failed" && out.Status != "retrying" && out.Status != "dead_letter" {
		return errors.New("invalid outcome")
	}
	if out.Delay < 0 || out.Delay > time.Hour {
		return errors.New("invalid retry delay")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	result := out.Result
	r, err := tx.Exec(ctx, `UPDATE deliveries SET status=$4,last_response_status=NULLIF($5,0),last_error=NULLIF($6,''),lease_token=NULL,lease_until=NULL,updated_at=now(),
 next_attempt_at=CASE WHEN $4='retrying' THEN now()+$7::bigint*interval '1 millisecond' ELSE next_attempt_at END,
 dead_letter_at=CASE WHEN $4='dead_letter' THEN now() ELSE NULL END
 WHERE id=$1 AND organization_id=$2 AND lease_token=$3 AND status='processing' AND lease_until>now()`, task.ID, task.OrganizationID, task.Token, out.Status, result.Status, result.Error, out.Delay.Milliseconds())
	if err != nil {
		return err
	}
	if r.RowsAffected() != 1 {
		return errors.New("processing lease lost")
	}
	r, err = tx.Exec(ctx, `UPDATE delivery_attempts SET response_status=NULLIF($4,0),duration_ms=$5,error_message=NULLIF($6,'') WHERE organization_id=$1 AND delivery_id=$2 AND attempt_number=$3`, task.OrganizationID, task.ID, task.Attempt, result.Status, result.Duration.Milliseconds(), result.Error)
	if err != nil {
		return err
	}
	if r.RowsAffected() != 1 {
		return errors.New("attempt missing")
	}
	if err = enqueueOutcome(ctx, tx, task.OrganizationID, task.ID, out); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Recover closes unknown attempts and durably schedules recovery, preserving the snapshotted budget.
func (s *Store) Recover(ctx context.Context, defaults domain.RetryPolicy) error {
	if !defaults.Valid() {
		return errors.New("invalid retry policy")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id::text,organization_id::text,attempts,COALESCE(max_attempts,$1),COALESCE(retry_initial_ms,$2),COALESCE(retry_max_ms,$3),COALESCE(retry_multiplier,$4)
 FROM deliveries WHERE status='processing' AND lease_until<=now() ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED`, defaults.MaxAttempts, defaults.Initial.Milliseconds(), defaults.Max.Milliseconds(), defaults.Multiplier)
	if err != nil {
		return err
	}
	var tasks []domain.DeliveryTask
	for rows.Next() {
		var t domain.DeliveryTask
		var initial, maximum int64
		if err := rows.Scan(&t.ID, &t.OrganizationID, &t.Attempt, &t.Policy.MaxAttempts, &initial, &maximum, &t.Policy.Multiplier); err != nil {
			rows.Close()
			return err
		}
		t.Policy.Initial = time.Duration(initial) * time.Millisecond
		t.Policy.Max = time.Duration(maximum) * time.Millisecond
		tasks = append(tasks, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, t := range tasks {
		out := t.Policy.Decide(t.Attempt, domain.DeliveryResult{Error: "interrupted_unknown_outcome"}, rand.Float64())
		if _, err = tx.Exec(ctx, `UPDATE delivery_attempts SET error_message='interrupted_unknown_outcome' WHERE organization_id=$1 AND delivery_id=$2 AND attempt_number=$3`, t.OrganizationID, t.ID, t.Attempt); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE deliveries SET status=$2,last_error='interrupted_unknown_outcome',lease_until=NULL,lease_token=NULL,next_attempt_at=now()+$3::bigint*interval '1 millisecond',updated_at=now(),dead_letter_at=CASE WHEN $2='dead_letter' THEN now() ELSE NULL END,max_attempts=$4,retry_initial_ms=$5,retry_max_ms=$6,retry_multiplier=$7 WHERE id=$1`, t.ID, out.Status, out.Delay.Milliseconds(), t.Policy.MaxAttempts, t.Policy.Initial.Milliseconds(), t.Policy.Max.Milliseconds(), t.Policy.Multiplier); err != nil {
			return err
		}
		if err = enqueueOutcome(ctx, tx, t.OrganizationID, t.ID, out); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
