# AI-Assisted Engineering Workflow

## Tooling and honesty statement

The implementation was produced in one **Claude Code** session (Anthropic Claude, cloud environment), working from the assessment PDF and the starter repository, under the candidate's direction. The candidate's instructions set the constraints: minimum code, reuse the starter, keep `legacy_processor.py`, no frontend, preserve git history, report only real test results. Every claim below comes from that session. Nothing here was invented to meet a count.

> Candidate: before submitting, add your own review notes. Be ready to explain every module in the technical discussion (§12.4 of the brief).

## 1. Architecture before prompting

These decisions were fixed *before* any implementation code was generated. They come from the repository audit and the brief:

**Schema and ownership**
- `tenants` (slug, webhook secret, SHA-256 API key hash, CRM URL) owns `leads`, which owns `qualification_results` (1:1), `outbox_events` (1:1) and `lead_notes`.
- Every tenant-owned row carries `tenant_id`. Children use the composite FK `(tenant_id, lead_id) → leads(tenant_id, id)`, so a child cannot cross tenants.
- `UNIQUE (tenant_id, external_lead_id)` and `UNIQUE (tenant_id, idempotency_key)`.

**State transitions**
- Lead: `INGESTED → SCORED → DISPATCH_PENDING → DISPATCHED | DISPATCH_FAILED`, plus `FAILED_PERMANENT` for poisoned qualification.
- Outbox: `PENDING → DISPATCHED | FAILED`, and `FAILED → PENDING` only by tenant-authorised replay.

**Idempotency and locking**
- Webhook: one `INSERT … ON CONFLICT DO NOTHING RETURNING id`. Only the request that inserted the row enqueues. No check-then-insert.
- Qualification: `SELECT … FOR UPDATE SKIP LOCKED WHERE status='INGESTED'`, so one LLM call per lead even with duplicate or redelivered tasks.
- Dispatch: an atomic lease claim (`UPDATE … WHERE status='PENDING' AND lease expired RETURNING`). `attempts` is a fencing token on the result write.
- Deterministic `X-Delivery-ID = uuid5(tenant:lead)`, reused across retries, replay and reconciliation.

**Transaction boundaries and tenant context**
- Every DB unit of work is `tenant_session(tenant_id)`: `BEGIN; SET LOCAL app.current_tenant_id`. The context dies with the transaction.
- Qualification result, outbox row and status change commit in one transaction. The CRM HTTP call is outside any transaction.
- Celery tasks receive `tenant_id` as an explicit JSON argument. The correlation id goes in a task header and is also persisted on the lead.

**Outbox, retry and reconciliation**
- Transient failures: exponential backoff with full jitter.
- Malformed LLM output: at most 2 correction calls.
- CRM attempts capped in the database.
- Beat sweep re-enqueues stale `INGESTED` leads and unleased stale `PENDING` deliveries. It only enqueues, so it is safe to repeat.

**Security boundaries and failure assumptions**
- The app role is `NOSUPERUSER NOBYPASSRLS`, with RLS `ENABLE` + `FORCE`.
- Pre-tenant lookups go only through three `SECURITY DEFINER` functions.
- HMAC over the raw bytes, compared in constant time.
- Assumptions: webhooks are retried concurrently, the LLM may return HTTP 200 with garbage, the CRM may 503 for long periods, and a worker may die at any line.

## 2. Session record

| Session | Purpose | Record |
|---|---|---|
| Claude Code session `session_01SrdNjqkMimQNd9ZQp1jFtp` | Audit, design, implementation, debugging, tests, docs | https://claude.ai/code/session_01SrdNjqkMimQNd9ZQp1jFtp (private to the candidate's account; **export or share-link to be attached by the candidate**) |
| Claude Code desktop session (Windows, no Docker) | Rebuilt the project in a clean folder, added `scripts/run_local.py`, ran the full suite natively, found and fixed D6 and D7, updated the evidence | Local desktop session; export the transcript from the app and attach it |

How the session ran, in order. Each step was verified before the next.
1. Read the 15-page brief and every starter file. Wrote the audit (legacy defects L1–L11 in ARCHITECTURE.md §8). Spotted that the mock LLM's global every-7th-call malformed reply made "exactly one LLM call" nondeterministic.
2. Models + Alembic `0001`, then `0002` (RLS, role, definer functions). Ran upgrade → downgrade → upgrade against Postgres 15.
3. Webhook, tenant APIs, Celery tasks, outbox, mock extensions. Booted the full Compose stack and ran a manual signed webhook end to end (`DISPATCHED`, 3 CRM attempts, correlation id visible in worker logs).
4. Unit and integration tests. Fixed failures. Added regression tests for defects found in review.
5. Documentation, then a clean-start verification run.

## 3. AI critique and defect-catch log

These are real defects in code the assistant generated during this session. Each was caught by running the code or by reviewing it, then fixed and covered by a test or check.

### D1. Multi-statement SQL in one Alembic `op.execute` (asyncpg)
- **Suggested:** migration `0002` initially put the role creation, grants, four functions and RLS policies into a single `op.execute("""…; …; …""")` string.
- **Why wrong:** asyncpg runs every statement as a prepared statement, and PostgreSQL rejects several commands in one prepared statement. The migration could never apply, and because Alembic runs the whole upgrade in one transaction, `0001` was rolled back with it.
- **Identified by:** running `alembic upgrade head` against Postgres 15: `PostgresSyntaxError: cannot insert multiple commands into a prepared statement`. `\dp leads` then showed no tables.
- **Change:** a `run(*statements)` helper that issues one statement per `op.execute`.
- **Proof:** `upgrade head → downgrade base → upgrade head` succeeds, and every clean `docker compose up` migrates from an empty volume.

### D2. Unanchored regex used as an enum filter
- **Suggested:** `status: Query(pattern="|".join(LEAD_STATUSES))` for `GET /v1/leads`.
- **Why wrong:** Pydantic/FastAPI `pattern` is a *search*, not a full match, so `XDISPATCHEDX` or `DISPATCHED;…` passed validation. That is weak input validation on a tenant API: anything containing a status name gets through.
- **Identified by:** self-review of the generated route. Confirmed with a `TypeAdapter` check: the unanchored pattern accepted `XDISPATCHEDX`, the anchored one rejected it.
- **Change:** `pattern=f"^({'|'.join(LEAD_STATUSES)})$"`; `tier` was already anchored.
- **Proof:** `test_list_filters` asserts 422 for `bogus`, `XDISPATCHEDX` and `DISPATCHED;`.

### D3. Log context leaking between Celery tasks (misattributed tenant in logs)
- **Suggested:** the `reconcile` task logged `reconcile.completed` without binding its own context.
- **Why wrong:** prefork worker processes reuse `contextvars` across tasks. The sweep's log line inherited the *previous* task's `correlation_id`, `tenant_id` and `lead_id`, which attributes cross-tenant maintenance work to one tenant's lead and corrupts traces.
- **Identified by:** reviewing which code paths call `obs.bind()`. `qualify_lead` and `dispatch_outbox` reset context in `_start`; `reconcile` did not.
- **Change:** `reconcile` binds a fresh `reconcile-<hex>` correlation id and clears tenant and lead.
- **Proof:** `test_reconcile_does_not_inherit_previous_task_log_context`. Run against the previous `tasks.py` it fails with `assert ('previous-tenant' is None)`; against the fix it passes.

### D4. Task time limit shorter than the LLM retry budget
- **Suggested:** `task_soft_time_limit=30, task_time_limit=45`.
- **Why wrong:** one qualification may make 1 + 2 correction calls with a 10 s timeout each (30 s) while holding the lead's row lock. A slow but valid chain would be killed at the soft limit mid-transaction, wasting LLM calls and leaving the work to reconciliation.
- **Identified by:** reviewing the configured limits against `LLM_TIMEOUT_SECONDS × (1 + LLM_MAX_CORRECTIONS)`.
- **Change:** 60 s soft / 90 s hard, with the reasoning in a comment.
- **Proof:** configuration review only. No test drives a 30 s LLM delay, so this is labelled review evidence, not test evidence.

### D5. Misleading test fixture: interval passed as a string to asyncpg
- **Suggested:** the synthetic crash-state fixture passed `'1 hour'` as a bound parameter and cast it with `CAST(:age AS interval)`.
- **Why wrong:** asyncpg encodes parameters by the server-inferred type and needs a `timedelta` for `interval`. All five crash-recovery tests errored in setup, so the recovery logic was never exercised.
- **Identified by:** the first full integration run: `DataError: invalid input for query argument $8: '1 hour' ('str' object has no attribute 'days')`.
- **Change:** pass integer seconds and use `make_interval(secs => :age)`.
- **Proof:** the five recovery tests now run and pass, and each asserts concrete attempt counts and CRM records.

### D6. No-Docker runner started the Celery worker with a pooled async engine
- **Suggested:** the first version of `scripts/run_local.py` (written in a later, no-Docker Claude Code session) passed one shared environment to every process. Compose sets `DB_NULLPOOL=true` only on `worker`; the runner did not.
- **Why wrong:** each Celery task runs `asyncio.run(...)`, so it gets a new event loop. A pooled asyncpg connection is tied to the loop that opened it, so the next task to reuse it fails. Every `qualify_lead` and `reconcile` task failed, leads stayed `INGESTED`, and the webhook tests timed out.
- **Identified by:** the first native test run hung. `.local/logs/worker.log` showed `InterfaceError: cannot perform operation: another operation is in progress` on every task.
- **Change:** `spawn()` takes per-process env overrides. The worker and beat get `DB_NULLPOOL="true"`; the API keeps its pool for edge latency.
- **Proof:** the next native run had no worker errors, and the integration suite ran to completion (README "Latest result").

### D7. A new TLS context for every outbound HTTP call
- **Suggested:** `async with httpx.AsyncClient(timeout=...)` inside `llm._call` and `forward_to_crm`, i.e. a new client for each LLM call and each CRM attempt.
- **Why wrong:** a new `AsyncClient` builds a fresh SSL context and loads the CA bundle. Measured here, that is 270–310 ms per client on Windows, even when the URL is plain `http://`. Tasks averaged 0.84 s, so the 4-thread worker fell behind under the test-suite load. CRM retries meant to run after 0.05–0.35 s ran 8–10 s later, and `test_correlation_id_propagates_to_worker_and_crm` timed out after 45 s in two native runs.
- **Identified by:** the worker log showed `retry: Retry in 0.35s` followed by the next attempt 9 s later. Timing the pieces put asyncpg connect at ~30 ms, `asyncio.run` at ~1 ms and `httpx.AsyncClient()` at ~300 ms; `AsyncClient(verify=shared_ctx)` took 0.2 ms.
- **Change:** one module-level `SSL_CONTEXT` in `legacy_processor.py`, passed as `verify=` by both clients. Certificate verification is unchanged; it uses the same certifi bundle.
- **Proof:** the next clean native run (README "Latest result").

## 4. How generated code was constrained

- Ran focused tests after each phase. Never reported a test count that wasn't read from pytest output.
- Required every concurrency or isolation claim to have a test that uses the real database, broker and worker, not in-process fakes.
- Labelled synthetic-state tests and stubbed-transport unit tests as such in README.md.
- Rejected generated shortcuts that would weaken guarantees: no superuser app connection, no `create_all()`, no RLS bypass for the beat sweep (definer functions instead), no pickle.
