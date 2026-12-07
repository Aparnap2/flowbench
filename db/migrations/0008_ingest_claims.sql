-- 0008: durable claim leases, fencing generation, and stored payload (5.1).
--
-- `app.ingest_receipts` remains the authoritative accept-before-202 record.
-- A worker claims an open receipt by writing `app.execution_state`; the claim
-- transaction commits before the handler runs, so no database transaction is
-- held open while an event is processed.
--
-- `attempt` is the fencing generation: every claim increments it. A worker may
-- only finish or release the row while its `attempt` and `worker_id` still
-- match, so a worker whose lease expired cannot overwrite a newer claim.
--
-- `payload_json` stores the canonical event at accept time. A restart can
-- reconstruct the work from the durable receipt without the original HTTP
-- request. Existing rows created before this migration have no payload; the
-- column stays nullable so the migration never invents event content.

ALTER TABLE app.ingest_receipts
    ADD COLUMN IF NOT EXISTS receipt_id uuid;

UPDATE app.ingest_receipts
SET receipt_id = gen_random_uuid()
WHERE receipt_id IS NULL;

ALTER TABLE app.ingest_receipts
    ALTER COLUMN receipt_id SET DEFAULT gen_random_uuid(),
    ALTER COLUMN receipt_id SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS ingest_receipts_receipt_id_idx
    ON app.ingest_receipts (receipt_id);

ALTER TABLE app.ingest_receipts
    ADD COLUMN IF NOT EXISTS payload_json text;

ALTER TABLE app.execution_state
    ADD COLUMN IF NOT EXISTS worker_id text,
    ADD COLUMN IF NOT EXISTS claimed_at timestamptz,
    ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz;

-- The claim query looks for open receipts and the absence of an active lease.
CREATE INDEX IF NOT EXISTS execution_state_active_claim_idx
    ON app.execution_state (run_id, lease_expires_at)
    WHERE state = 'claimed';

COMMENT ON COLUMN app.ingest_receipts.receipt_id IS
    'Stable receipt identifier returned for both new and duplicate acceptance.';
COMMENT ON COLUMN app.ingest_receipts.payload_json IS
    'Canonical lead event JSON stored at accept time so restart can reconstruct work.';
COMMENT ON COLUMN app.execution_state.attempt IS
    'Fencing generation: incremented on every claim; stale completions are rejected.';
COMMENT ON COLUMN app.execution_state.worker_id IS
    'Worker that currently owns the claim, or the last worker that did.';
COMMENT ON COLUMN app.execution_state.claimed_at IS
    'When the current (or last) claim was taken.';
COMMENT ON COLUMN app.execution_state.lease_expires_at IS
    'A claimed row becomes reclaimable after this instant.';
