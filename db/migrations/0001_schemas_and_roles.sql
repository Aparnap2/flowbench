-- 0001: schemas, least-privilege roles, and database-level isolation.
--
-- Three schemas separate trust domains:
--   bench  benchmark controller: runs, workload, costs, faults, verdicts
--   sim    CRM simulator: authoritative business state + request/audit logs
--   app    implementation-owned durable state (receipts, execution records)
--
-- n8n keeps its own database (`n8n`, created by db/init/01-n8n-database.sh).
-- It must never be able to connect to this database or read bench/sim.
--
-- Roles are created NOLOGIN here. `scripts/migrate.py` upgrades them to LOGIN
-- with a password read from the environment, so no credential ever appears in
-- SQL or in source control.

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        'flowbench_controller',
        'flowbench_sim',
        'flowbench_app',
        'flowbench_verifier'
    ]
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', role_name);
        END IF;
        -- Re-assert safe attributes even if the role already existed.
        EXECUTE format(
            'ALTER ROLE %I NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS',
            role_name
        );
    END LOOP;
END
$$;

CREATE SCHEMA IF NOT EXISTS bench;
CREATE SCHEMA IF NOT EXISTS sim;
CREATE SCHEMA IF NOT EXISTS app;

COMMENT ON SCHEMA bench IS 'Benchmark controller state: runs, workload, costs, faults, verdicts.';
COMMENT ON SCHEMA sim IS 'CRM simulator: authoritative business state and request/audit logs.';
COMMENT ON SCHEMA app IS 'Implementation-owned durable state. Implementations may only touch this schema.';

-- No implicit database access. Every role needs an explicit CONNECT grant.
DO $$
BEGIN
    EXECUTE format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO flowbench_controller, flowbench_sim, flowbench_app, flowbench_verifier',
        current_database()
    );
    -- n8n is provisioned separately and must not reach benchmark tables.
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'n8n') THEN
        EXECUTE format('REVOKE ALL ON DATABASE %I FROM n8n', current_database());
    END IF;
END
$$;

-- Nothing outside the three schemas should be usable by these roles.
REVOKE ALL ON SCHEMA public FROM PUBLIC;
