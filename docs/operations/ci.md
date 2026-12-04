# Continuous integration

_Implemented 2026-12-04 (task 0.7). No repository secrets are required._

`.github/workflows/ci.yml` runs on every pull request, on pushes to `main`, and
on manual dispatch. A new push cancels the previous run for the same ref.

## Jobs

| Job name (required check) | What it runs |
|---|---|
| `Lint & format` | `make lint` — Ruff format check + Ruff lint (including `T20`) |
| `Type check` | `make typecheck` — strict mypy |
| `Unit tests` | `pytest -m "not integration and not e2e"` |
| `Integration (PostgreSQL 17)` | real migrations, role connections, run isolation tests |

The integration job depends on the first three, so a red lint or typecheck does
not consume a PostgreSQL runner.

## Integration job setup

The job starts a `postgres:17` service, then:

1. generates a throwaway password for every application role and for `n8n`
   (`openssl rand -hex 16`, written to `$GITHUB_ENV`);
2. runs `scripts/ci_bootstrap_postgres.py` to create the `n8n` role, the `n8n`
   database, `workflow_entity`, and `probe.side_effect_attempt`;
3. applies the real migrations to the `flowbench` database;
4. runs the integration tests against PostgreSQL 17.

The only fixed credential is the ephemeral service password
(`flowbench_ci_admin`) used by the throwaway PostgreSQL container. It is not a
repository secret and cannot reach any real environment. Application-role
passwords are generated per run and never appear in the workflow file.

`scripts/ci_bootstrap_postgres.py` refuses to run outside GitHub Actions unless
`--force` is passed, so it cannot accidentally change the local n8n role or add
objects to the real n8n database.

Action majors are kept current (`actions/checkout@v7`, `astral-sh/setup-uv@v10.4.2`,
`actions/upload-artifact@v7`) so runners stay on supported Node versions.

## Artifacts

Unit and integration jobs write JUnit XML to `reports/tmp/` and upload that
directory on failure (`if: failure()`). The workflow log remains the primary
record; artifacts are for triage.

## Local parity

```bash
make ci                 # lint + typecheck + unit tests, no containers
```

For the integration job locally, the same PostgreSQL 17 and Redis stack is used
by the benchmark:

```bash
make up
make migrate
make test-integration
```

The local stack uses the n8n containers and the real `n8n` database, so the CI
bootstrap script is not part of the local path.

## Branch protection

Configure these required status checks on `main`:

- `Lint & format`
- `Type check`
- `Unit tests`
- `Integration (PostgreSQL 17)`

Recommended settings: require the branch to be up to date, dismiss stale
reviews, forbid force pushes and deletions, and enforce the rules for admins.

## Deliberate limits

- No end-to-end benchmark or n8n-container job yet. Phase 10 adds the full
  fault/evidence run; adding it now would make CI slow before the workload and
  implementations exist.
- The integration job proves schema, role, migration, and isolation behaviour.
  It does not prove that n8n queue mode works; that remains a separate,
  explicitly labelled experiment.
- Dependency caching is keyed on `uv.lock`. A lockfile change invalidates the
  cache.
