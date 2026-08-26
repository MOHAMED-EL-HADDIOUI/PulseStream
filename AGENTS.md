# AGENTS.md

## Commands

Dev loop (Python 3.11+, `pip install -r requirements-dev.txt`; no venv/lockfile):

```bash
make test        # python -m pytest tests -m "not e2e" -q  (unit + integration, skips e2e)
make lint        # ruff check . && ruff format --check shared producers quality models api benchmarks chaos scripts tests
make typecheck   # mypy shared quality models api  (only these four)
```

- Single test: `python -m pytest tests/test_ulid.py -v` or `python -m pytest tests -k test_name -v`
- Unit-only (no Docker): `python -m pytest tests -m "not integration and not e2e" -q`
- Integration: `python -m pytest tests/integration -q` — needs Docker Desktop + `testcontainers`; otherwise skipped
- `e2e` (tests/e2e/) never runs in `make test` or CI python job; run manually
- Dashboard (separate toolchain, no Python): `cd dashboard && npm ci && npm run typecheck` (tsc) / `npm run build`
- CI order is `ruff check` -> `ruff format --check` -> `mypy` -> unit tests -> integration tests -> `docker compose ... config --quiet` (see `.github/workflows/ci.yml`)
- On Windows without `make`, run the underlying command directly — every Makefile target is one line
- Run Python from repo root; imports are flat (`from shared.config import ...`). `tests/conftest.py` puts the root on `sys.path` and provides `fake_registry` (in-process Confluent-compatible registry at `/apis/ccompat/v6`) and `repo_root`

## Stack topology (Docker Compose profiles)

Compose file: `infra/docker/docker-compose.yml`, profile-gated. `cp .env.example .env` first (compose defaults match `.env.example` so `docker compose config` works even without `.env`). Start order matters:

1. `make up-core` (Kafka KRaft, Apicurio Registry, Postgres, MinIO, ClickHouse, Redis)
2. `make up-streaming` (Flink session cluster on :8084, Trino on :8083, Spark)
3. `make bootstrap` (topics + Avro schemas + registries + Iceberg DDL — needs Trino healthy)
4. `make submit-flink` (runs `mvn -f flink/pom.xml package` Java 11, then `scripts/submit_flink_jobs.py` uploads jar via Flink REST)

Reduced topologies (core only, partial) are supported states, not breakage. All host ports bind `127.0.0.1` only. Full bring-up: `make up-all`.

## Environment variables

Two namespaces (`.env.example` is canonical): host-side processes (producers, benchmarks, chaos, quality/models CLIs) read `*_HOST` vars via `shared/config.Settings`; compose services use in-container names (`kafka:9092` vs `localhost:9094`). In-container `environment:` outranks `env_file: ../../.env` so host values don't leak into containers.

- Gotcha: `MINIO_ENDPOINT` defaults to `http://minio:9000` in-container — host-run Spark/Iceberg jobs must override to `http://localhost:9000`
- Startup guards: API (`api/main.py:148`) and ingest (`api/ingest.py:41`) call `shared/security.py:64` `ensure_production_secret` and **refuse to start** on any placeholder in `{"change-me-in-production","change…tion",""}` unless `PULSESTREAM_ALLOW_INSECURE_SECRETS=1`. Redis requires a password (`REDIS_PASSWORD`, default `pulsestream-redis`; host connects via `REDIS_URL`). `models/train.py:198` aborts instead of silently training on synthetic rows unless `--force-synthetic` or `PULSESTREAM_ALLOW_SYNTHETIC_TRAINING=1`
- Env names are a platform contract: renaming one requires updating `infra/docker/docker-compose.yml`, Dockerfiles, `shared/config.py`, and `docs/DATA_CONTRACTS.md` §12 together
- DDL ownership is single-owner: Postgres `scripts/seed_registry.py`, ClickHouse `infra/docker/clickhouse/init/01_init.sql`, Iceberg `scripts/bootstrap_iceberg.py` via Trino

## Data contracts are the source of truth

Topics (`contracts/topics.yaml`), Avro schemas (`contracts/schemas/*.avsc`), DDL, DLQ failure reasons, and env vars are documented in `docs/DATA_CONTRACTS.md`. Schema subjects use `<topic>-value` and registry `BACKWARD` mode: add nullable fields with defaults; never rename/retype. `scripts/bootstrap_schemas.py` registers v1, sets `BACKWARD`, then registers `Event-v2` under `raw.events-value`. If you change any contract surface, update `DATA_CONTRACTS.md` in the same PR.

## Lint/typecheck scope quirks

- Ruff `extend-exclude` (`pyproject.toml:10`): `flink`, `spark`, `dashboard`, `dbt`, `artifacts`, `reports` — `ruff check .` respects this, `ruff format --check` is explicitly scoped to `shared producers quality models api benchmarks chaos scripts tests`
- Mypy `files` (`pyproject.toml:23`): only `shared`, `quality`, `models`, `api`. New Python outside those dirs gets no type checking by default. Flink is a Java 11 Maven project (`flink/pom.xml`, shaded jar `flink/target/pulsestream-flink-1.0.jar`) — never lint/typecheck it as Python
