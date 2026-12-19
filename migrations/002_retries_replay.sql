ALTER TABLE deliveries
 ADD COLUMN max_attempts integer CHECK(max_attempts BETWEEN 1 AND 100),
 ADD COLUMN retry_initial_ms bigint CHECK(retry_initial_ms BETWEEN 10 AND 3600000),
 ADD COLUMN retry_max_ms bigint CHECK(retry_max_ms BETWEEN 10 AND 3600000),
 ADD COLUMN retry_multiplier integer CHECK(retry_multiplier BETWEEN 2 AND 10),
 ADD COLUMN dead_letter_at timestamptz,
 ADD CONSTRAINT delivery_retry_snapshot CHECK (
  (max_attempts IS NULL AND retry_initial_ms IS NULL AND retry_max_ms IS NULL AND retry_multiplier IS NULL)
  OR (max_attempts IS NOT NULL AND retry_initial_ms IS NOT NULL AND retry_max_ms IS NOT NULL AND retry_multiplier IS NOT NULL AND retry_initial_ms<=retry_max_ms)
 );
-- Phase 2 had no stored policy: preserve the PRD defaults for existing attempted executions.
UPDATE deliveries SET max_attempts=8,retry_initial_ms=5000,retry_max_ms=3600000,retry_multiplier=2 WHERE attempts>0;
ALTER TABLE outbox_messages ADD COLUMN kind text NOT NULL DEFAULT 'delivery' CHECK(kind IN ('delivery','dead_letter'));
CREATE UNIQUE INDEX outbox_dead_letter_once ON outbox_messages(delivery_id) WHERE kind='dead_letter';
CREATE INDEX deliveries_status_cursor ON deliveries(organization_id,status,created_at DESC,id DESC);
CREATE INDEX deliveries_endpoint_cursor ON deliveries(organization_id,endpoint_id,created_at DESC,id DESC);
CREATE INDEX attempts_cursor ON delivery_attempts(organization_id,delivery_id,attempted_at DESC,id DESC);
CREATE TABLE delivery_replays (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 organization_id uuid NOT NULL REFERENCES organizations(id),
 original_delivery_id uuid NOT NULL,
 new_delivery_id uuid NOT NULL UNIQUE,
 idempotency_key text CHECK(octet_length(idempotency_key) BETWEEN 1 AND 200),
 requested_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(organization_id,original_delivery_id) REFERENCES deliveries(organization_id,id),
 FOREIGN KEY(organization_id,new_delivery_id) REFERENCES deliveries(organization_id,id),
 UNIQUE(organization_id,original_delivery_id,idempotency_key)
);
