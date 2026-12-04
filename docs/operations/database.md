# Database schemas, roles, and migrations

_Implemented 2026-12-04 (task 0.4). Verified against PostgreSQL 17.12._

## Topology

One benchmark-owned PostgreSQL 17 instance (`127.0.0.1:5433`) hosts two
databases:

| Database | Owner | Purpose |
|---|---|---|
| `flowbench` | `flowbench` (admin) | benchmark, simulator, and implementation state |
| `n8n` | `n8n` | n8n's own workflow/execution tables and the fault probe schema |

They are separate databases, not separate schemas in one database. The `n8n`
role has **no CONNECT privilege** on `flowbench`, so isolation is enforced by
PostgreSQL rather than by convention.

Inside `flowbench`, three schemas separate trust domains:

| Schema | Owner | Contents |
|---|---|---|
| `bench` | `flowbench` | runs, workload, verification verdicts, cost ledger, fault records, maintenance |
| `sim` | `flowbench` | authoritative CRM state, CRM audit log, simulator request log |
| `app` | `flowbench` | implementation-owned receipts, execution state, execution records |

Schemas are owned by the admin role. Application roles receive `USAGE` only and
cannot create objects.

## Role matrix

Roles are cluster-wide and are created `NOLOGIN` by migration `0001`. They get
`LOGIN` plus a password only when `make migrate` runs with the corresponding
password variable present.

| Role | bench | sim | app | Intended use |
|---|---|---|---|---|
| `flowbench_controller` | full DML | `SELECT`; `INSERT` only on `simulator_request_log`; `DELETE` for reset | `SELECT`, `DELETE` | benchmark orchestration, Mockoon log ingestion, per-run reset |
| `flowbench_sim` | none | full DML | none | CRM simulator / enrichment call logging |
| `flowbench_app` | none | none | full DML | Python implementation (and any containerised implementation) |
| `flowbench_verifier` | `SELECT` | `SELECT` | none | independent read-only verification |
| `n8n` | none (different database) | none | none | n8n queue deployment |

The controller can read CRM state but cannot insert or update it. The verifier
writes nothing at all: it reads authoritative state and emits a verdict, and the
controller persists that verdict into `bench.verification_results`. This keeps
"who decided" separate from "who can alter the evidence".

The migration registry `bench.schema_migrations` is read-only to the controller;
only the migration runner (admin) writes it.

## Connection strings

Passwords come from `.env` and are never written into source, SQL, reports, or
logs.

```text
postgresql://flowbench_controller:<FLOWBENCH_CONTROLLER_PASSWORD>@localhost:5433/flowbench
postgresql://flowbench_sim:<FLOWBENCH_SIM_PASSWORD>@localhost:5433/flowbench
postgresql://flowbench_app:<FLOWBENCH_APP_PASSWORD>@localhost:5433/flowbench
postgresql://flowbench_verifier:<FLOWBENCH_VERIFIER_PASSWORD>@localhost:5433/flowbench
postgresql://n8n:<N8N_DB_PASSWORD>@localhost:5433/n8n
```

The admin DSN (`POSTGRES_USER` / `POSTGRES_PASSWORD`) is used only by
migrations and tests. It must not be mounted into an implementation container.

## Secret provisioning

```bash
make env       # creates .env, fills every empty secret with a random value
make migrate   # applies migrations, then ALTER ROLE ... LOGIN PASSWORD ...
```

- `.env` is git-ignored; `.env.example` contains empty role-password slots.
- `make env` never overwrites a non-empty secret and never prints one.
- The migration SQL contains no `PASSWORD` literal. The runner reads the value
  from the environment and binds it with `psycopg.sql.Literal`.
- Roles stay `NOLOGIN` if a password variable is missing. The runner reports
  which roles were not provisioned instead of inventing credentials.

## Migrations

Files live in `db/migrations/` and are named `NNNN_lower_snake.sql`.

```bash
make migrate                              # apply pending migrations
uv run python scripts/migrate.py --status # show applied/pending, change nothing
uv run python scripts/migrate.py --no-provision-roles
```

Rules enforced by `flowbench/db/migrate.py`:

1. **Ordered and contiguous** — versions start at 1 with no gaps or duplicates;
   an invalid filename fails the run.
2. **Checksummed** — every applied file's SHA-256 is stored. Editing an applied
   migration fails with "changed after it was applied"; add a new migration
   instead.
3. **No silent recreation** — there is no drop/recreate path. A missing file for
   an applied version fails with "the file is missing".
4. **One transaction per migration** — a failure rolls back that migration only.
5. **Concurrency-safe** — a PostgreSQL advisory lock prevents two runners from
   applying the same migration at once.

Migrations are forward-only. A destructive change requires a new migration with
an explicit data-migration step; the tooling never drops existing data on its
own.

## Run isolation

Every run-scoped table carries `run_id`. The uniqueness that matters is scoped
to the run:

- `bench.workload_events`: `PRIMARY KEY (run_id, event_id)`, `UNIQUE (run_id, sequence)`
- `sim.crm_records`: `PRIMARY KEY (run_id, business_key)` — the authoritative
  `UNIQUE(run_id, business_key)` (D10/D21)
- `app.ingest_receipts`: `PRIMARY KEY (run_id, event_id)`, `correlation_id NOT NULL`
- `app.execution_state`: `PRIMARY KEY (run_id, event_id)`
- `app.execution_records`: `UNIQUE (run_id, event_id, attempt_number)`

Two repetitions may therefore use the same event IDs and business keys without
contaminating each other. Cleanup is explicit and per-run:

```bash
uv run python scripts/reset_run.py --run-id demo-001 --dry-run
uv run python scripts/reset_run.py --run-id demo-001 --yes
# or: make reset-run RUN_ID=demo-001
```

The reset runs in one transaction, deletes only rows matching that `run_id`, and
never drops tables or touches another run. It requires `--yes`; `--dry-run`
counts without deleting.

Audit history survives implementation container restarts because it lives in
PostgreSQL, not in the implementation container. Recreating the Python or n8n
container does not remove `sim` or `app` rows.

## Verifying the contract

The acceptance checks are executable, not prose:

```bash
make test-integration
```

`tests/test_db_integration.py` creates a throwaway PostgreSQL 17 database, applies
the real migrations, then connects with each role's real password and asserts:

1. a clean database initialises with the expected 13 tables;
2. migrations re-run as a no-op;
3. a changed checksum and a missing applied file both fail clearly;
4. the controller can write `bench`, read `sim`, and cannot insert/update CRM rows;
5. the simulator owns `sim` and cannot read `bench`/`app`;
6. the app can write `app` and cannot read/write `sim` or `bench`;
7. the verifier can read CRM state and audit history but cannot insert, update,
   or delete anything;
8. `n8n` cannot connect to the `flowbench` database at all;
9. the n8n database and its credentials still work;
10. two runs can share event/business keys, and duplicates inside one run fail;
11. a reset removes only the target run.

Observed on 2026-12-04: **12 integration tests passed** in 2.4 s against
PostgreSQL 17.12. The live privilege matrix (`has_schema_privilege` /
`has_table_privilege`) matched the table above exactly.

The n8n database was unchanged by the migration: 6 workflows, 159 executions,
and `probe.side_effect_attempt` still present; all four containers healthy.

## Deliberate limitations

- **No row-level security.** Isolation is enforced by schema/role grants plus
  `run_id` filters. RLS is a future hardening step if a single controller role
  must be prevented from seeing another run inside the same schema.
- **The controller can delete run rows.** That is required for reset. It cannot
  insert or update CRM records, so a reset cannot fabricate an outcome.
- **The verifier has no write path.** The controller persists its verdict. The
  verifier's independence comes from reading authoritative state directly, not
  from owning a table.
- **`sim` has no foreign key to `bench`.** Cross-schema FKs would force the
  simulator role to hold references on benchmark tables. `run_id` is a logical
  key; the controller creates the run before the simulator receives traffic.
- **n8n's internal tables are not mirrored into `bench`/`sim`/`app`.** The
  fault harness reads them through the n8n API and database for observation
  only; they are not benchmark-owned state.
