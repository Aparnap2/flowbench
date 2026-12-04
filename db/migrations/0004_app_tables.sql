-- 0004: implementation-owned durable state.
--
-- The Python implementation (and, through its own database but the same
-- conceptual contract, n8n) writes here. It must never read sim or bench.
--
-- Receipts are written before the 202 response (D25/D33). The controller can
-- find accepted events that never reached a terminal state and redeliver them;
-- that is what makes interruption recovery measurable.

CREATE TABLE app.ingest_receipts (
    run_id text NOT NULL,
    event_id text NOT NULL,
    implementation text NOT NULL,
    payload_hash text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    terminal_status text
        CHECK (terminal_status IN ('success', 'failed', 'escalated', 'invalid', 'pending')),
    terminal_at timestamptz,
    PRIMARY KEY (run_id, event_id),
    CHECK (terminal_status IS NULL OR terminal_at IS NOT NULL)
);

CREATE INDEX ingest_receipts_open_idx
    ON app.ingest_receipts (run_id, terminal_status)
    WHERE terminal_status IS NULL;

COMMENT ON TABLE app.ingest_receipts IS
    'Durable accept-before-202 receipt. Open receipts (terminal_status NULL) are redelivery candidates.';

CREATE TABLE app.execution_state (
    run_id text NOT NULL,
    event_id text NOT NULL,
    implementation text NOT NULL,
    state text NOT NULL,
    attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, event_id)
);

CREATE INDEX execution_state_run_state_idx
    ON app.execution_state (run_id, state);

CREATE TABLE app.execution_records (
    execution_id text PRIMARY KEY,
    run_id text NOT NULL,
    event_id text NOT NULL,
    implementation text NOT NULL,
    attempt_number integer NOT NULL CHECK (attempt_number >= 1),
    started_at timestamptz NOT NULL,
    completed_at timestamptz,
    status text NOT NULL,
    error_class text,
    recovery_action text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, event_id, attempt_number),
    CHECK (completed_at IS NULL OR completed_at >= started_at)
);

CREATE INDEX execution_records_run_event_idx
    ON app.execution_records (run_id, event_id);
