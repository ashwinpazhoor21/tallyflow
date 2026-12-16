-- Tallyflow schema. One database holds three things:
--   1. the engine: workflows, their append-only history, and the task queue
--   2. the double-entry ledger
--   3. a simulated payment provider (stands in for an external API)

-------------------------------------------------------------------------------
-- Engine
-------------------------------------------------------------------------------

-- One row per workflow instance. status is a cached summary; history is the
-- source of truth.
CREATE TABLE IF NOT EXISTS workflows (
    id           text PRIMARY KEY,
    type         text        NOT NULL,
    input        jsonb       NOT NULL,
    status       text        NOT NULL DEFAULT 'running'
                 CHECK (status IN ('running', 'completed', 'failed', 'blocked')),
    result       jsonb,
    error        text,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at  timestamptz
);

-- Append-only event history. (workflow_id, seq) is the primary key, so two
-- writers can never both append event number N: the second insert fails.
-- Rows are never updated or deleted by the engine.
CREATE TABLE IF NOT EXISTS history (
    workflow_id    text        NOT NULL REFERENCES workflows(id),
    seq            integer     NOT NULL,
    kind           text        NOT NULL,
    name           text        NOT NULL DEFAULT '',
    payload        jsonb,
    error          text,
    attempt        integer     NOT NULL DEFAULT 0,
    worker_id      text        NOT NULL DEFAULT '',
    fencing_token  bigint      NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (workflow_id, seq)
);

-- The task queue: one row per workflow that still has work to do.
--   visible_at     the row can be claimed when visible_at <= now(). Claiming
--                  pushes it to now() + lease (the lease); heartbeats push it
--                  further; a timer or retry backoff sets it to the wake time.
--   fencing_token  incremented on every claim. Every write a worker makes for
--                  this workflow must carry the token it claimed with, so a
--                  worker whose lease lapsed cannot commit.
CREATE TABLE IF NOT EXISTS tasks (
    workflow_id    text        PRIMARY KEY REFERENCES workflows(id),
    state          text        NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'done', 'blocked')),
    visible_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_owner    text,
    fencing_token  bigint      NOT NULL DEFAULT 0,
    claims         integer     NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS tasks_claimable ON tasks (visible_at) WHERE state = 'ready';

-------------------------------------------------------------------------------
-- Ledger (double entry; amounts in cents)
-------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS accounts (
    id              text   PRIMARY KEY,
    balance         bigint NOT NULL DEFAULT 0,
    -- Only system accounts that represent money outside the ledger (funding
    -- sources, payout sinks) may go negative.
    allow_negative  boolean NOT NULL DEFAULT false
);

-- A transfer is a set of entries that sum to zero. idempotency_key makes a
-- retried posting return the original transfer instead of posting twice.
CREATE TABLE IF NOT EXISTS transfers (
    id               bigserial PRIMARY KEY,
    idempotency_key  text      NOT NULL UNIQUE,
    workflow_id      text      NOT NULL DEFAULT '',
    kind             text      NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS entries (
    id           bigserial PRIMARY KEY,
    transfer_id  bigint NOT NULL REFERENCES transfers(id),
    account_id   text   NOT NULL REFERENCES accounts(id),
    amount       bigint NOT NULL CHECK (amount <> 0)   -- negative = debit, positive = credit
);
CREATE INDEX IF NOT EXISTS entries_account ON entries (account_id);
CREATE INDEX IF NOT EXISTS entries_transfer ON entries (transfer_id);
CREATE INDEX IF NOT EXISTS transfers_workflow ON transfers (workflow_id);

-------------------------------------------------------------------------------
-- Simulated payment provider
-------------------------------------------------------------------------------

-- Operations the provider has applied, keyed by the caller's idempotency key.
CREATE TABLE IF NOT EXISTS provider_ops (
    idempotency_key  text PRIMARY KEY,
    payment_id       text   NOT NULL,
    op               text   NOT NULL,
    amount           bigint NOT NULL,
    status           text   NOT NULL,   -- 'ok' or 'declined'
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS provider_ops_payment ON provider_ops (payment_id, op);

-------------------------------------------------------------------------------
-- Measurement only
-------------------------------------------------------------------------------

-- Every side-effect call (provider or ledger), including retries and
-- re-executions after a crash. Used only to measure how often steps ran more
-- than once (at-least-once delivery); correctness never depends on it.
CREATE TABLE IF NOT EXISTS effect_calls (
    id               bigserial PRIMARY KEY,
    idempotency_key  text   NOT NULL,
    worker_id        text   NOT NULL,
    fencing_token    bigint NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
