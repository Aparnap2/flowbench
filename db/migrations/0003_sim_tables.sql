-- 0003: CRM simulator tables.
--
-- `crm_records` is the authoritative business state. Its primary key enforces
-- UNIQUE(run_id, business_key) (D10/D21), so a duplicate delivery or repeat lead
-- collapses to one row per run. Every create/update attempt is recorded in
-- `crm_audit_log` even when it changes nothing, so the verifier can distinguish
-- "no duplicate row" from "no duplicate attempt" (D10).
--
-- `simulator_request_log` is written by the controller from Mockoon transaction
-- logs and by the CRM service for its own calls (D37/D39). Per-call duration is
-- nullable because Mockoon does not expose it.

CREATE TABLE sim.crm_records (
    run_id text NOT NULL,
    business_key text NOT NULL,
    event_id text NOT NULL,
    record_data jsonb NOT NULL,
    received_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    accepted_event_id text NOT NULL,
    accepted_received_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, business_key)
);

CREATE INDEX crm_records_run_event_idx
    ON sim.crm_records (run_id, event_id);

COMMENT ON TABLE sim.crm_records IS
    'Authoritative CRM state. Last-write-wins by received_at, tie-broken by event_id (D27).';

CREATE TABLE sim.crm_audit_log (
    audit_id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    business_key text NOT NULL,
    event_id text NOT NULL,
    operation text NOT NULL
        CHECK (operation IN ('create', 'update', 'reject', 'duplicate')),
    outcome text NOT NULL,
    attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    request_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    observed_state jsonb,
    occurred_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX crm_audit_log_run_business_idx
    ON sim.crm_audit_log (run_id, business_key);
CREATE INDEX crm_audit_log_run_event_idx
    ON sim.crm_audit_log (run_id, event_id);

COMMENT ON TABLE sim.crm_audit_log IS
    'Append-only during a run: every CRM create/update/duplicate/reject attempt is recorded. Rows are removed only by an explicit reset of that same run.';

CREATE TABLE sim.simulator_request_log (
    request_id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    event_id text NOT NULL,
    implementation text NOT NULL,
    attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    source text NOT NULL CHECK (source IN ('enrichment', 'crm', 'notification')),
    method text NOT NULL,
    path text NOT NULL,
    status_code integer,
    duration_ms numeric(12, 3),
    fault text,
    correlation_id text,
    requested_at timestamptz NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX simulator_request_log_run_source_idx
    ON sim.simulator_request_log (run_id, source);
CREATE INDEX simulator_request_log_run_event_idx
    ON sim.simulator_request_log (run_id, event_id);

COMMENT ON TABLE sim.simulator_request_log IS
    'Every enrichment/CRM/notification call, attributed by X-FlowBench-* correlation IDs (D37/D39).';
