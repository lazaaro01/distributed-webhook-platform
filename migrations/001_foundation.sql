CREATE TABLE organizations (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), name text NOT NULL CHECK(length(name) BETWEEN 1 AND 200),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE api_keys (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL REFERENCES organizations(id),
 name text NOT NULL CHECK(length(name) BETWEEN 1 AND 200), key_hash bytea NOT NULL UNIQUE CHECK(octet_length(key_hash)=32),
 last_used_at timestamptz, revoked_at timestamptz, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX api_keys_org ON api_keys(organization_id, created_at, id);
CREATE TABLE endpoints (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL REFERENCES organizations(id),
 url text NOT NULL, description text NOT NULL DEFAULT '', secret_encrypted bytea NOT NULL,
 enabled boolean NOT NULL DEFAULT true, deleted_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(organization_id,id)
);
CREATE INDEX endpoints_org ON endpoints(organization_id,created_at,id) WHERE deleted_at IS NULL;
CREATE TABLE endpoint_subscriptions (
 organization_id uuid NOT NULL, endpoint_id uuid NOT NULL, event_type text NOT NULL CHECK(length(event_type) BETWEEN 1 AND 200),
 PRIMARY KEY(organization_id,endpoint_id,event_type), FOREIGN KEY(organization_id,endpoint_id) REFERENCES endpoints(organization_id,id)
);
CREATE INDEX subscriptions_type ON endpoint_subscriptions(organization_id,event_type);
CREATE TABLE events (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL REFERENCES organizations(id),
 event_type text NOT NULL, payload bytea NOT NULL CHECK(octet_length(payload)<=65536) CHECK(convert_from(payload,'UTF8')::jsonb IS NOT NULL), idempotency_key text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(organization_id,idempotency_key), UNIQUE(organization_id,id)
);
CREATE INDEX events_org_cursor ON events(organization_id,created_at DESC,id DESC);
CREATE INDEX events_type_cursor ON events(organization_id,event_type,created_at DESC,id DESC);
CREATE TABLE deliveries (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL,
 event_id uuid NOT NULL, endpoint_id uuid NOT NULL,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','processing','succeeded','retrying','failed','dead_letter')),
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0), next_attempt_at timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz, lease_token uuid, last_response_status integer, last_error text,
 replay_of uuid, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(organization_id,id),
 FOREIGN KEY(organization_id,event_id) REFERENCES events(organization_id,id),
 FOREIGN KEY(organization_id,endpoint_id) REFERENCES endpoints(organization_id,id),
 FOREIGN KEY(organization_id,replay_of) REFERENCES deliveries(organization_id,id)
);
CREATE UNIQUE INDEX deliveries_initial_unique ON deliveries(event_id,endpoint_id) WHERE replay_of IS NULL;
CREATE INDEX deliveries_due ON deliveries(next_attempt_at,id) WHERE status IN ('pending','retrying');
CREATE INDEX deliveries_abandoned ON deliveries(lease_until) WHERE status='processing';
CREATE INDEX deliveries_org_cursor ON deliveries(organization_id,created_at DESC,id DESC);
CREATE TABLE delivery_attempts (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL, delivery_id uuid NOT NULL,
 attempt_number integer NOT NULL CHECK(attempt_number>0), response_status integer, response_body_excerpt text,
 duration_ms bigint CHECK(duration_ms>=0), error_message text, attempted_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(delivery_id,attempt_number), FOREIGN KEY(organization_id,delivery_id) REFERENCES deliveries(organization_id,id)
);
CREATE TABLE outbox_messages (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(), organization_id uuid NOT NULL, delivery_id uuid NOT NULL,
 available_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(),
 FOREIGN KEY(organization_id,delivery_id) REFERENCES deliveries(organization_id,id)
);
CREATE INDEX outbox_pending ON outbox_messages(available_at,id) WHERE published_at IS NULL;
