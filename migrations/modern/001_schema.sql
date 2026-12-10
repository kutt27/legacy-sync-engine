CREATE TABLE IF NOT EXISTS schema_migrations (
    version    text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS customers (
    entity_id    uuid PRIMARY KEY,
    legacy_id    integer,
    name         text NOT NULL,
    email        text,
    phone        text,
    credit_limit numeric(18, 2) NOT NULL DEFAULT 0,
    status       text NOT NULL DEFAULT 'active',
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
    entity_id   uuid PRIMARY KEY,
    legacy_id   integer,
    customer_id uuid NOT NULL REFERENCES customers (entity_id),
    order_no    text NOT NULL UNIQUE,
    total       numeric(18, 2) NOT NULL DEFAULT 0,
    status      text NOT NULL DEFAULT 'new',
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS order_lines (
    entity_id    uuid PRIMARY KEY,
    legacy_id    integer,
    order_id     uuid NOT NULL REFERENCES orders (entity_id),
    product_code text NOT NULL,
    quantity     integer NOT NULL DEFAULT 1,
    unit_price   numeric(18, 2) NOT NULL DEFAULT 0,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- sync_entity_state is the canonical-side view of what we believe both sides agree on.
-- version_vector lets us distinguish fast-forward from true concurrency.
CREATE TABLE IF NOT EXISTS sync_entity_state (
    entity_id        uuid PRIMARY KEY,
    entity_type      text NOT NULL,
    legacy_table     text NOT NULL,
    legacy_pk        text NOT NULL,
    version_vector   jsonb NOT NULL DEFAULT '{}'::jsonb,
    content_hash     bytea NOT NULL,
    last_applied_seq bigint NOT NULL DEFAULT 0,
    pending_conflict boolean NOT NULL DEFAULT false,
    deleted          boolean NOT NULL DEFAULT false,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sync_identity (
    entity_id    uuid PRIMARY KEY,
    legacy_table text NOT NULL,
    legacy_pk    text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (legacy_table, legacy_pk)
);

-- sync_applied is the idempotency ledger. change_id is deterministic, so duplicate
-- delivery collides on the primary key and becomes a no-op.
CREATE TABLE IF NOT EXISTS sync_applied (
    change_id  text PRIMARY KEY,
    entity_id  uuid NOT NULL,
    direction  text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sync_conflict (
    id          bigserial PRIMARY KEY,
    entity_id   uuid NOT NULL,
    entity_type text NOT NULL,
    base        jsonb,
    local       jsonb,
    remote      jsonb,
    resolution  jsonb,
    policy      text NOT NULL,
    status      text NOT NULL DEFAULT 'resolved',
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- sync_delivery stores downstream batches until the agent acks them, so a dropped
-- stream can be resumed without loss.
CREATE TABLE IF NOT EXISTS sync_delivery (
    id         bigserial PRIMARY KEY,
    agent_id   text NOT NULL,
    seq        bigint NOT NULL,
    payload    bytea NOT NULL,
    attempts   integer NOT NULL DEFAULT 0,
    acked_at   timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (agent_id, seq)
);

CREATE INDEX IF NOT EXISTS ix_sync_delivery_unacked
    ON sync_delivery (agent_id, seq) WHERE acked_at IS NULL;

-- modern_outbox is written in the same transaction as a business row, giving us
-- exact ordering and zero capture cost on the modern side.
CREATE TABLE IF NOT EXISTS modern_outbox (
    id           bigserial PRIMARY KEY,
    entity_id    uuid NOT NULL,
    entity_type  text NOT NULL,
    op           text NOT NULL,
    payload      jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX IF NOT EXISTS ix_modern_outbox_unpublished
    ON modern_outbox (id) WHERE published_at IS NULL;

INSERT INTO schema_migrations (version) VALUES ('001_schema.sql')
ON CONFLICT (version) DO NOTHING;
