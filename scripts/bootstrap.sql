-- Schema for the CDC / zero-downtime lab.
-- Applied to the publisher, then copied to each subscriber verbatim with pg_dump --schema-only,
-- which is what most teams actually do when they prepare a logical-replication target.
--
-- Note: sequences are NOT part of the logical replication stream in PostgreSQL 16.
-- The subscriber's sequences are created by the dump starting at 1, and stay there until
-- someone syncs them. That is the trap experiment C measures.

CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE shop.customers (
    id          bigserial PRIMARY KEY,
    email       text NOT NULL,
    name        text NOT NULL,
    region      text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE shop.orders (
    id              bigserial PRIMARY KEY,
    customer_id     bigint NOT NULL,
    status          text NOT NULL,
    amount          numeric(12,2) NOT NULL,
    idempotency_key text NOT NULL UNIQUE,
    payload         text NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE shop.order_events (
    id          bigserial PRIMARY KEY,
    order_id    bigint NOT NULL,
    event_type  text NOT NULL,
    payload     text NOT NULL DEFAULT '',
    at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE shop.sessions (
    id          bigserial PRIMARY KEY,
    customer_id bigint NOT NULL,
    state       text NOT NULL,
    at          timestamptz NOT NULL DEFAULT now()
);

-- Transactional outbox: written in the same transaction as the business change,
-- drained by a relay that publishes to the outside world exactly once (idempotency_key).
CREATE TABLE shop.outbox (
    id              bigserial PRIMARY KEY,
    aggregate_id    bigint NOT NULL,
    event_type      text NOT NULL,
    payload         jsonb NOT NULL,
    idempotency_key text NOT NULL UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now(),
    processed_at    timestamptz
);

-- Heartbeat table used to measure end-to-end replication latency (commit -> visible).
CREATE TABLE shop.hb (
    id      bigserial PRIMARY KEY,
    t_send  timestamptz NOT NULL,
    note    text
);

CREATE INDEX ON shop.order_events (order_id);
CREATE INDEX ON shop.outbox (created_at) WHERE processed_at IS NULL;
CREATE INDEX ON shop.orders (customer_id);

GRANT USAGE ON SCHEMA shop TO lab;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA shop TO lab;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA shop TO lab;

-- The replication user only reads: it needs SELECT for the initial table copy.
GRANT USAGE ON SCHEMA shop TO repl;
GRANT SELECT ON ALL TABLES IN SCHEMA shop TO repl;

-- Published by schema: every table in shop, present and future, is in the stream.
-- A schema publication also means the subscriber must own/have every table before
-- the subscription copies data.
CREATE PUBLICATION pub_shop FOR TABLES IN SCHEMA shop;
