-- 0007: evidence columns for simulator request-log ingestion (task 3.4).
--
-- `source_uuid` is the Mockoon transaction UUID: ingestion is idempotent
-- via a partial unique index on (run_id, source_uuid), so re-paging the
-- admin log never duplicates rows. CRM self-logged rows carry NULL here.
-- `execution_id` mirrors the X-FlowBench-Execution-Id correlation header.
-- `configured_latency_ms` records the latency configured on the matched
-- Mockoon response, kept separate from observed `duration_ms` (Mockoon
-- does not expose per-call duration; the CRM middleware measures its own).

ALTER TABLE sim.simulator_request_log
    ADD COLUMN IF NOT EXISTS source_uuid text;

ALTER TABLE sim.simulator_request_log
    ADD COLUMN IF NOT EXISTS execution_id text;

ALTER TABLE sim.simulator_request_log
    ADD COLUMN IF NOT EXISTS configured_latency_ms integer
        CHECK (configured_latency_ms IS NULL OR configured_latency_ms >= 0);

CREATE UNIQUE INDEX IF NOT EXISTS simulator_request_log_source_uuid_idx
    ON sim.simulator_request_log (run_id, source_uuid)
    WHERE source_uuid IS NOT NULL;

COMMENT ON COLUMN sim.simulator_request_log.source_uuid IS
    'Mockoon transaction UUID; ingestion dedupe key with run_id (D79).';
COMMENT ON COLUMN sim.simulator_request_log.execution_id IS
    'X-FlowBench-Execution-Id propagated by the caller, when present.';
COMMENT ON COLUMN sim.simulator_request_log.configured_latency_ms IS
    'Latency configured on the matched Mockoon response; distinct from observed duration_ms.';
