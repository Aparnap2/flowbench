-- 0005: least-privilege grants.
--
-- Matrix (schema.table -> role):
--
--   bench.*                  controller: SELECT/INSERT/UPDATE/DELETE
--                            verifier:   SELECT
--   sim.crm_records          sim:        SELECT/INSERT/UPDATE/DELETE
--                            verifier:   SELECT
--                            controller: SELECT/DELETE (reset only, never INSERT/UPDATE)
--   sim.crm_audit_log        sim:        SELECT/INSERT/UPDATE/DELETE
--                            verifier:   SELECT
--                            controller: SELECT/DELETE (reset only)
--   sim.simulator_request_log sim:       SELECT/INSERT/UPDATE/DELETE
--                            verifier:   SELECT
--                            controller: SELECT/INSERT/DELETE (Mockoon log ingestion + reset)
--   app.*                    app:        SELECT/INSERT/UPDATE/DELETE
--                            controller: SELECT/DELETE (receipt redelivery view + reset)
--
-- The controller may read CRM state but can never fabricate or mutate it. The
-- verifier writes nothing: it reads and emits a verdict, and the controller
-- persists that verdict into bench.verification_results. This keeps "who
-- decided" and "who can alter the evidence" separate.

GRANT USAGE ON SCHEMA bench TO flowbench_controller, flowbench_verifier;
GRANT USAGE ON SCHEMA sim TO flowbench_sim, flowbench_verifier, flowbench_controller;
GRANT USAGE ON SCHEMA app TO flowbench_app, flowbench_controller;

-- bench -------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bench TO flowbench_controller;
GRANT SELECT ON ALL TABLES IN SCHEMA bench TO flowbench_verifier;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bench TO flowbench_controller;

-- The migration registry is owned by the migration runner. The controller may
-- inspect it but must not rewrite applied history.
REVOKE INSERT, UPDATE, DELETE ON bench.schema_migrations FROM flowbench_controller;

-- sim ---------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sim TO flowbench_sim;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA sim TO flowbench_sim;
GRANT SELECT ON ALL TABLES IN SCHEMA sim TO flowbench_verifier;

GRANT SELECT ON ALL TABLES IN SCHEMA sim TO flowbench_controller;
GRANT INSERT ON sim.simulator_request_log TO flowbench_controller;
GRANT USAGE, SELECT ON SEQUENCE sim.simulator_request_log_request_id_seq TO flowbench_controller;
GRANT DELETE ON ALL TABLES IN SCHEMA sim TO flowbench_controller;

-- app ---------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO flowbench_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA app TO flowbench_app;
GRANT SELECT, DELETE ON ALL TABLES IN SCHEMA app TO flowbench_controller;

-- Future tables created by the migration runner inherit the owning/read roles.
-- Controller access to new sim tables is deliberately NOT defaulted: log
-- ingestion is an explicit per-table grant so a future CRM table cannot become
-- writable by the controller by accident.
ALTER DEFAULT PRIVILEGES IN SCHEMA bench
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flowbench_controller;
ALTER DEFAULT PRIVILEGES IN SCHEMA bench
    GRANT SELECT ON TABLES TO flowbench_verifier;
ALTER DEFAULT PRIVILEGES IN SCHEMA bench
    GRANT USAGE, SELECT ON SEQUENCES TO flowbench_controller;

ALTER DEFAULT PRIVILEGES IN SCHEMA sim
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flowbench_sim;
ALTER DEFAULT PRIVILEGES IN SCHEMA sim
    GRANT SELECT ON TABLES TO flowbench_verifier;
ALTER DEFAULT PRIVILEGES IN SCHEMA sim
    GRANT USAGE, SELECT ON SEQUENCES TO flowbench_sim;

ALTER DEFAULT PRIVILEGES IN SCHEMA app
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flowbench_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA app
    GRANT SELECT, DELETE ON TABLES TO flowbench_controller;
ALTER DEFAULT PRIVILEGES IN SCHEMA app
    GRANT USAGE, SELECT ON SEQUENCES TO flowbench_app;
