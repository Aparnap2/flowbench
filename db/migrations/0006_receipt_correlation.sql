-- 0006: persist the correlation ID on ingest receipts.
--
-- A correlation ID is minted or accepted at ingress. If a caller supplied an
-- explicit X-FlowBench-Correlation-Id, deriving a value again from
-- (run_id, event_id) after a restart would break the trace. The receipt stores
-- the accepted ID verbatim; derived IDs are stored too, so redelivery does not
-- depend on the derivation rule staying unchanged.
--
-- The column is added nullable, backfilled for any existing row, and then made
-- NOT NULL. No row is dropped or recreated.

ALTER TABLE app.ingest_receipts
    ADD COLUMN IF NOT EXISTS correlation_id text;

UPDATE app.ingest_receipts
SET correlation_id = run_id || ':' || event_id
WHERE correlation_id IS NULL;

ALTER TABLE app.ingest_receipts
    ALTER COLUMN correlation_id SET NOT NULL;

CREATE INDEX IF NOT EXISTS ingest_receipts_correlation_idx
    ON app.ingest_receipts (correlation_id);

COMMENT ON COLUMN app.ingest_receipts.correlation_id IS
    'Correlation ID accepted at ingress. Redelivery reuses it verbatim (D69).';
