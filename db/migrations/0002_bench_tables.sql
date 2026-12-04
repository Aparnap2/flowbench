-- 0002: benchmark controller tables.
--
-- Every run-scoped table carries `run_id`. Unique business keys are scoped by
-- run so two repetitions can never contaminate each other (D21).

CREATE TABLE bench.benchmark_runs (
    run_id text PRIMARY KEY,
    benchmark_name text NOT NULL,
    implementation text NOT NULL,
    implementation_version text NOT NULL DEFAULT 'unknown',
    workload_seed bigint NOT NULL,
    configuration jsonb NOT NULL DEFAULT '{}'::jsonb,
    contract_version text NOT NULL,
    dataset_hash text NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'completed', 'failed', 'aborted')),
    started_at timestamptz,
    completed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (completed_at IS NULL OR started_at IS NULL OR completed_at >= started_at)
);

CREATE INDEX benchmark_runs_implementation_started_idx
    ON bench.benchmark_runs (implementation, started_at DESC);

COMMENT ON TABLE bench.benchmark_runs IS
    'One row per benchmark invocation. Contract and dataset hashes make a run reproducible.';

CREATE TABLE bench.workload_events (
    run_id text NOT NULL REFERENCES bench.benchmark_runs (run_id) ON DELETE CASCADE,
    event_id text NOT NULL,
    sequence integer NOT NULL CHECK (sequence >= 0),
    payload jsonb NOT NULL,
    base_expected_outcome text NOT NULL,
    duplicate_mode text NOT NULL DEFAULT 'none',
    fault_class text NOT NULL DEFAULT 'none',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, event_id),
    UNIQUE (run_id, sequence)
);

CREATE INDEX workload_events_fault_idx
    ON bench.workload_events (run_id, fault_class);

COMMENT ON TABLE bench.workload_events IS
    'Generated dataset. base_expected_outcome is the pre-fault expectation; scenario policy refines it (D23).';

CREATE TABLE bench.verification_results (
    run_id text NOT NULL,
    event_id text NOT NULL,
    verified boolean NOT NULL,
    record_created boolean NOT NULL,
    duplicate_detected boolean NOT NULL,
    data_correct boolean NOT NULL,
    verification_errors jsonb NOT NULL DEFAULT '[]'::jsonb,
    verifier_version text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, event_id),
    FOREIGN KEY (run_id, event_id)
        REFERENCES bench.workload_events (run_id, event_id) ON DELETE CASCADE
);

CREATE INDEX verification_results_verified_idx
    ON bench.verification_results (run_id, verified);

COMMENT ON TABLE bench.verification_results IS
    'Authoritative per-event verdict produced by the read-only verifier and persisted by the controller.';

CREATE TABLE bench.cost_records (
    cost_id bigserial PRIMARY KEY,
    run_id text NOT NULL REFERENCES bench.benchmark_runs (run_id) ON DELETE CASCADE,
    execution_id text,
    event_id text,
    cost_category text NOT NULL
        CHECK (cost_category IN ('api', 'infrastructure', 'human', 'maintenance', 'llm')),
    provider text,
    quantity numeric(18, 6) NOT NULL,
    unit_price numeric(18, 8) NOT NULL,
    total_cost numeric(18, 8) NOT NULL,
    currency char(3) NOT NULL,
    attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    is_retry boolean NOT NULL DEFAULT false,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX cost_records_run_category_idx
    ON bench.cost_records (run_id, cost_category);

COMMENT ON TABLE bench.cost_records IS
    'Layer A ledger rows. Attempt/retry are reported subsets, never added twice (D26).';

CREATE TABLE bench.fault_events (
    run_id text NOT NULL REFERENCES bench.benchmark_runs (run_id) ON DELETE CASCADE,
    fault_id text NOT NULL,
    fault_type text NOT NULL,
    target_service text NOT NULL,
    injection_time timestamptz NOT NULL,
    duration_seconds numeric(12, 3),
    expected_behavior text NOT NULL,
    observed_behavior jsonb NOT NULL DEFAULT '{}'::jsonb,
    parameters jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, fault_id)
);

CREATE TABLE bench.maintenance_records (
    maintenance_id bigserial PRIMARY KEY,
    run_id text REFERENCES bench.benchmark_runs (run_id) ON DELETE CASCADE,
    implementation text NOT NULL,
    change_type text NOT NULL,
    engineering_minutes numeric(10, 2) NOT NULL DEFAULT 0,
    test_minutes numeric(10, 2) NOT NULL DEFAULT 0,
    regressions integer NOT NULL DEFAULT 0,
    notes text,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX maintenance_records_run_implementation_idx
    ON bench.maintenance_records (run_id, implementation);
