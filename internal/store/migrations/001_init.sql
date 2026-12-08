-- Batches: one row per POST /v1/batches. The client's Idempotency-Key is
-- unique, so a retried request maps back to the original batch.
CREATE TABLE IF NOT EXISTS batches (
    id               uuid PRIMARY KEY,
    idempotency_key  text NOT NULL UNIQUE,
    request_hash     text NOT NULL,
    total            int  NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);

-- Contacts: one row per unique (batch key, normalized input).
-- ids are UUIDv7 (time-ordered) so inserts append to the right edge of the
-- primary-key B-tree instead of splitting random pages.
CREATE TABLE IF NOT EXISTS contacts (
    id                  uuid PRIMARY KEY,
    batch_id            uuid NOT NULL REFERENCES batches(id),
    idem_key            text NOT NULL,
    input_email         text,
    input_name          text NOT NULL,
    input_domain        text NOT NULL,
    input_linkedin      text,
    status              text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','enriching','enriched','synced','dead')),
    attempts            int  NOT NULL DEFAULT 0,
    last_error          text,
    result              jsonb,
    confidence          real,
    providers           text[],
    created_at          timestamptz NOT NULL DEFAULT now(),
    enqueued_at         timestamptz,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    processing_ms       int,
    enriched_at         timestamptz,
    synced_at           timestamptz,
    sync_lease_until    timestamptz,
    sync_attempts       int NOT NULL DEFAULT 0
);

-- Idempotency: the only thing standing between a re-submit and duplicate work.
CREATE UNIQUE INDEX IF NOT EXISTS contacts_idem_key_uq ON contacts (idem_key);
-- GET /v1/batches/{id} aggregates status counts per batch: index-only scan.
CREATE INDEX IF NOT EXISTS contacts_batch_status_idx ON contacts (batch_id, status);
-- Outbox sweeper: rows that never made it onto the stream, or got stuck.
-- Partial index stays tiny because finished rows drop out of it.
CREATE INDEX IF NOT EXISTS contacts_sweep_idx ON contacts (updated_at)
    WHERE status IN ('pending','enriching');
-- CRM sync queue: enriched-but-not-synced rows in enrichment order.
CREATE INDEX IF NOT EXISTS contacts_sync_idx ON contacts (enriched_at)
    WHERE status = 'enriched';
