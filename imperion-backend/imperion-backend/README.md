# Imperion Lead Ingestion, AI Qualification & CRM Sync Engine

Multi-tenant webhook ingestion → asynchronous LLM qualification → transactional-outbox delivery to each tenant's CRM.
Built from the Imperion backend assessment starter. This copy is a plain source folder/zip without `.git`. For submission, commit it on top of a clone of the starter so the original history is preserved (brief §10.2).

- Design, schema, RLS, state machine, recovery and the `legacy_processor.py` audit: [ARCHITECTURE.md](ARCHITECTURE.md)
- AI usage, session record and defect-catch log: [AI_WORKFLOW.md](AI_WORKFLOW.md)

## Prerequisites

With Docker (the brief's reviewer path):

- Docker Engine 24+ with Docker Compose v2
- Free local ports 5432, 6379, 8000, 8001
- No API keys: the default path uses the bundled offline mock LLM and mock CRM

Without Docker: see [Run without Docker](#run-without-docker-windows-macos-linux).

## Run it

```bash
cp .env.example .env
docker compose up --build -d          # postgres, redis, mock_services, api, worker, beat
docker compose exec api pytest -v     # unit + Docker integration suite
```

Migrations run automatically: the `api` container starts with `alembic upgrade head && python -m app.seed && uvicorn ...`.
The worker and beat only start after `api` is healthy. To run migrations by hand:

```bash
docker compose exec api alembic upgrade head      # apply
docker compose exec api alembic downgrade base    # roll back everything
```

There is no `Base.metadata.create_all()` anywhere; the schema exists only through `alembic/versions/`.

Check readiness (PostgreSQL, Redis and a live Celery worker):

```bash
curl -s localhost:8000/health/ready
# {"status":"ready","checks":{"postgres":true,"redis":true,"celery_worker":true}}
```

## Run without Docker (Windows, macOS, Linux)

Needs Python 3.11+ and PostgreSQL 15+ binaries (`initdb`, `pg_ctl`, `psql`, `createdb`; on Windows the EDB zip or installer). No Redis install is needed: `scripts/fake_redis_server.py` serves a Redis-compatible broker in-process (fakeredis). Docker Compose still uses real Redis 7.

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements-local.txt
copy .env.example .env
$env:PG_BIN = "C:\path\to\postgresql\bin"          # folder holding pg_ctl.exe
.venv\Scripts\python scripts\run_local.py --test    # boot everything, run pytest -v, shut down
.venv\Scripts\python scripts\run_local.py           # boot everything and keep it running (Ctrl+C stops)
.venv\Scripts\python scripts\send_sample_webhook.py # in a 2nd shell, with TEST_API_URL=http://127.0.0.1:58000
```

`run_local.py` creates a cluster in `.local/pgdata` (owner `imperion`), then runs `alembic upgrade head` (the migration command) and `python -m app.seed`, and starts mock services (:58001), the API (:58000), a Celery worker and Celery Beat. Ports are 55432/56379/58000/58001 so it does not clash with anything on the default ports; override them with `LOCAL_PG_PORT`, `LOCAL_REDIS_PORT`, `LOCAL_API_PORT` and `LOCAL_MOCK_PORT`. Logs go to `.local/logs/`. On Windows the worker uses `--pool=threads` because Celery's prefork pool does not support Windows. The worker and beat run with `DB_NULLPOOL=true`, exactly as in Compose.

## Send a sample webhook

`app.seed` creates the demo tenant `acme` from `.env` (`DEMO_WEBHOOK_SECRET`, `DEMO_API_KEY`). The signature is the hex HMAC-SHA256 of the **exact body bytes**; `sha256=<hex>` and bare `<hex>` are both accepted.

```bash
BODY='{"external_lead_id":"demo-1","name":"Ada Lovelace","company":"Acme","email":"ada@example.com","message":"Need pricing and a demo this week","source":{"channel":"web"}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac local-dev-webhook-secret | cut -d' ' -f2)

curl -si -X POST localhost:8000/v1/webhooks/acme/leads \
  -H 'Content-Type: application/json' \
  -H "X-Imperion-Signature: sha256=$SIG" \
  -H 'X-Idempotency-Key: demo-1' \
  -H 'X-Correlation-ID: demo-corr-1' \
  -d "$BODY"
# HTTP/1.1 202 Accepted   {"lead_id":"...","status":"accepted"}
# Sending it again returns 200 {"status":"duplicate"} with the same lead_id.

sleep 3
curl -s localhost:8000/v1/leads -H 'X-API-Key: local-dev-api-key'
# status DISPATCHED, qualification tier HOT, delivery attempts 3
# (the supplied mock CRM answers 503, 503, then 200 for every new X-Delivery-ID)

docker compose logs worker | grep demo-corr-1     # JSON logs carry the same correlation_id
```

Other endpoints (all require `X-API-Key`; another tenant's lead id returns 404):

| Method | Path | Notes |
|---|---|---|
| GET | `/v1/leads?status=&tier=&limit=&offset=` | offset pagination, `limit` ≤ 100 |
| GET | `/v1/leads/{lead_id}` | lead + qualification + delivery state |
| POST | `/v1/leads/{lead_id}/replay` | re-queues a FAILED (or stuck PENDING) delivery with the same `X-Delivery-ID`; 409 if already dispatched |

Mock LLM: messages mentioning pricing/demo/buy/urgent score HOT, interested/evaluating/next quarter score WARM, anything else COLD. Chaos triggers in the message text: `TRIGGER_MALFORMED_ONCE`, `TRIGGER_MALFORMED_JSON`, `TRIGGER_SCHEMA_INVALID`, `TRIGGER_LLM_503_ONCE`. `POST localhost:8001/mock-crm/outage {"enabled": true}` makes the mock CRM return 503 for everything.

To use a real LLM, set `LLM_PROVIDER=openai`, `OPENAI_API_KEY`, and optionally `LLM_API_URL` / `LLM_MODEL` (any OpenAI-compatible chat-completions API). This path is implemented but **not exercised by the test suite**, which is offline by design.

## Tests

| Suite | Path | Needs | What it covers |
|---|---|---|---|
| Unit | `tests/unit/` | nothing | HMAC over raw bytes, Pydantic schema bounds, bounded LLM correction (with a stubbed transport), backoff + jitter, deterministic delivery id, payload parsing |
| Docker integration | `tests/integration/` | live stack | Real PostgreSQL 15, Redis 7, Celery worker and the mock services; nothing is mocked in-process |

Some integration tests build **synthetic database state** (`tests/helpers.py::insert_scored_lead`) to reproduce what a worker leaves behind when it dies after commit or mid-delivery. Those prove the recovery logic against the real database and broker; they do not kill a real process. `test_llm_correction_*` uses a stubbed LLM transport. None of the tests says anything about a real LLM provider or a real customer CRM.

### Latest result (verified in this build)

Environment: Windows 11, Python 3.14.4, pytest 9.2.0, PostgreSQL 15.20 (native binaries), fakeredis 2.41 TCP server as the Redis broker, Celery worker `--pool=threads --concurrency=4`, mock services and API under uvicorn. No Docker. Command, from a fresh `.local/` (new cluster, migrations from empty):

```powershell
.venv\Scripts\python scripts\run_local.py --test -- -v -s -rs
```

**59 collected, 59 passed, 0 failed, 0 skipped, 0 errored** (19 unit + 40 integration) in 112.7 s.

Measured in that run (`-s` output): 30 identical concurrent webhooks in 533 ms (1 × 202, 29 × 200); 50 in 505 ms (1 × 202, 49 × 200); edge latency over 30 sequential signed webhooks p50 6.3 ms, p95 14.5 ms, max 15.1 ms (client-side over HTTP to uvicorn, includes the DB insert and broker publish).

The Docker Compose path (`docker compose up --build -d && docker compose exec api pytest -v`) is unchanged, but it was **not run in this build** (no Docker on this machine). In this run Redis was fakeredis, not Redis 7; PostgreSQL, Celery, the worker, beat and the mock services were the real processes.

The integration suite waits up to 90 s for `/health/ready` before starting.

## Configuration

Every key is in [.env.example](.env.example) with a safe local default; `.env` is git-ignored. The app connects as `imperion_app` (`NOSUPERUSER NOBYPASSRLS`). `MIGRATION_DATABASE_URL` (the schema owner) is used only by Alembic, `app.seed` and test fixtures.

## Layout

```
app/
  main.py                 FastAPI: webhook edge, tenant APIs, health
  db.py                   engine, tenant_session() (SET LOCAL), SECURITY DEFINER lookups
  models.py               SQLAlchemy 2.0 models
  tasks.py                Celery: qualify_lead, dispatch_outbox, reconcile (beat)
  obs.py                  JSON logging + correlation context
  services/llm.py         LLM adapter + Pydantic output schema
  services/legacy_processor.py   audited legacy module (parsing, ingest, CRM forward)
  seed.py                 demo tenant
alembic/versions/         0001 schema, 0002 RLS + app role
mock_services/            supplied mock LLM + CRM (extended with stats/triggers)
tests/unit, tests/integration
```
