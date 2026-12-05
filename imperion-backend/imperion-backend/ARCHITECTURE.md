# Architecture

## 1. System overview

```mermaid
flowchart LR
  P[Webhook provider] -->|POST /v1/webhooks/slug/leads<br/>X-Imperion-Signature| API
  C[Tenant client] -->|X-API-Key<br/>GET /v1/leads, replay| API
  subgraph Docker Compose
    API[api: FastAPI] -->|INSERT .. ON CONFLICT<br/>SET LOCAL tenant| PG[(PostgreSQL 15<br/>RLS)]
    API -->|qualify_lead tenant_id, lead_id<br/>header x_correlation_id| R[(Redis broker)]
    R --> W[worker: Celery]
    B[beat: Celery Beat] -->|reconcile every 30 s| R
    W -->|SET LOCAL tenant| PG
    W -->|POST /mock-llm/qualify| M[mock_services]
    W -->|POST /mock-crm/leads<br/>X-Delivery-ID, X-Correlation-ID| M
  end
```

Request path (bounded, no external calls): verify HMAC → one `INSERT … ON CONFLICT DO NOTHING` → publish one Celery message → 202.
Everything slow or unreliable (LLM, CRM) runs in the worker.

## 2. Database schema

All tenant-owned tables carry `tenant_id`; children reference leads through a **composite FK `(tenant_id, lead_id) → leads(tenant_id, id)`**, so a row can never point at another tenant's lead.

| Table | Key columns | Constraints |
|---|---|---|
| `tenants` | `slug`, `webhook_secret`, `api_key_hash` (SHA-256), `crm_webhook_url` | unique slug, unique api_key_hash |
| `leads` | `external_lead_id`, `idempotency_key`, name/company/email/message, `source` jsonb, `raw_payload` jsonb, `status`, `last_error`, `correlation_id` | **unique (tenant_id, external_lead_id)**, unique (tenant_id, idempotency_key), unique (tenant_id, id), status CHECK |
| `qualification_results` | `score`, `tier`, `intent_category`, `reasoning` (≤250), `llm_attempts` | unique lead_id, CHECK 0–100, CHECK tier |
| `outbox_events` | `delivery_id` (uuid5), `payload` jsonb, `status`, `attempts`, `last_error`, `last_attempt_at`, `locked_until`, `dispatched_at` | unique lead_id, unique delivery_id, status CHECK |
| `lead_notes` | starter table, kept; now tenant-owned | composite FK |

Migrations: `0001_initial_schema` (tables, indexes), `0002_rls_and_app_role` (role, grants, functions, policies). Both downgrade cleanly.

## 3. Row-Level Security and the database role

- The app connects as **`imperion_app`: `NOSUPERUSER NOBYPASSRLS`**, with only `SELECT` on `tenants` and `SELECT, INSERT, UPDATE` on tenant tables (no DELETE, no DDL). The superuser `imperion` is used only for migrations, the demo seed and test fixtures.
- Every tenant table has `ENABLE` **and `FORCE`** ROW LEVEL SECURITY and one policy:
  `USING (tenant_id = app_current_tenant()) WITH CHECK (tenant_id = app_current_tenant())`, where
  `app_current_tenant() = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid`.
  No context, or an empty one, gives `NULL`, which matches nothing: **deny by default**.
- `app/db.py::tenant_session(tenant_id)` opens a transaction and runs `SET LOCAL app.current_tenant_id = '<uuid>'` first. The value is parsed with `uuid.UUID()` before being inlined, so it can't be used for injection. `SET LOCAL` disappears at COMMIT or ROLLBACK, so a pooled connection never carries a tenant into its next checkout (tested by checking `pg_backend_pid()` across checkouts).
- Before a tenant is known (webhook slug, API key, the beat sweep), three narrow **`SECURITY DEFINER`** functions are the only way across the boundary: `app_tenant_by_slug(slug)`, `app_tenant_by_api_key(hash)` and `app_tenant_ids()`. They have `search_path` pinned and `EXECUTE` revoked from PUBLIC.
- Application filters (`Lead.tenant_id == tenant_id`) are also kept as defence in depth. RLS is what actually enforces isolation.

## 4. Tenant context propagation

| Hop | How the tenant travels |
|---|---|
| HTTP webhook | `tenant_slug` → `app_tenant_by_slug` → HMAC verified with that tenant's secret → `tenant_session(tenant_id)` |
| HTTP API | `current_tenant` dependency (mandatory on every `/v1/leads*` route): `X-API-Key` → SHA-256 → `app_tenant_by_api_key` |
| Celery | **explicit task args** `[tenant_id, lead_id]` (JSON). Workers never use request-local state; every task opens its own `tenant_session(tenant_id)` |
| Beat sweep | `app_tenant_ids()`, then one `tenant_session` per tenant |
| Correlation id | `X-Correlation-ID` header (validated, otherwise generated) → contextvar → Celery header `x_correlation_id` → also stored on `leads.correlation_id`, so retries and reconciliation keep it → `X-Correlation-ID` on the CRM request |

## 5. Lead state machine and outbox

```
INGESTED ──qualify ok──▶ SCORED ──claim──▶ DISPATCH_PENDING ──CRM 2xx/409──▶ DISPATCHED
   │                                         │   ▲ retry (backoff)
   │ malformed x3 / permanent / retries out  │   │
   ▼                                         ▼   │ replay (API)
FAILED_PERMANENT                         DISPATCH_FAILED ─┘
```

1. **Ingest**: the webhook inserts the lead (`INGESTED`). Only the request whose INSERT returned a row enqueues `qualify_lead`.
2. **Qualify** (`tasks.qualify`): `SELECT … FOR UPDATE SKIP LOCKED WHERE status='INGESTED'`. A duplicate or redelivered task skips, so the LLM is called once per lead. In the **same transaction** it writes `qualification_results`, an `outbox_events` row (`PENDING`, deterministic `delivery_id`, full CRM payload) and `lead.status = SCORED`. The score and the intent to deliver commit together or not at all.
3. **Dispatch** (`tasks.dispatch`):
   - **Claim** in one statement: `UPDATE outbox SET locked_until = now()+lease, attempts = attempts+1 WHERE id=? AND status='PENDING' AND (locked_until IS NULL OR locked_until < now()) RETURNING *`. Concurrent claimers block on the row lock, re-check the predicate and get nothing (tested with 10 concurrent claims).
   - POST to the tenant CRM **outside** any transaction, with `X-Delivery-ID = uuid5(ns, "tenant:lead")`. The id is the same on every retry, replay and reconciliation.
   - Record the result with `attempts` as a **fencing token** (`WHERE attempts = <claimed value>`), so a worker whose lease expired cannot overwrite a newer attempt.
4. **Delivery outcomes**: 2xx, or **409 (CRM already has this delivery id)** → `DISPATCHED`. 408/429/5xx/transport errors → `PENDING` + `DISPATCH_PENDING`, then Celery retry after `backoff(n)`. Other 4xx, or `CRM_MAX_ATTEMPTS` (5) reached → `FAILED` + `DISPATCH_FAILED`, with `last_error` kept.
5. **Replay** (`POST /v1/leads/{id}/replay`, tenant-scoped): `FAILED` → `PENDING` with a fresh attempt budget and the **same** delivery id. A `PENDING` delivery is just nudged. `DISPATCHED` returns 409. Another tenant's lead returns 404.

Guarantee: **at-least-once delivery with idempotent receipt**. A scored lead always has a durable outbox row. The only way to create duplicates is a CRM that ignores `X-Delivery-ID`.

## 6. Failure handling, retries and recovery

| Failure | Handling | Limit |
|---|---|---|
| LLM 408/429/5xx, timeout, connection error | `TransientLLMError` → `self.retry(countdown=backoff(n))`, exponential with **full jitter**: `uniform(0, min(60, 0.5·2ⁿ))` | `LLM_MAX_RETRIES=5`, then `FAILED_PERMANENT` |
| LLM 200 with malformed JSON / schema violation | Re-prompted with the validation error (`LLM_MAX_CORRECTIONS=2`) | 3 calls total, then `FAILED_PERMANENT` |
| LLM non-retryable 4xx | `PermanentLLMError` | immediate `FAILED_PERMANENT` |
| CRM 503 storm | outbox retries with backoff | `CRM_MAX_ATTEMPTS=5`, then `DISPATCH_FAILED`, recover by replay |
| Worker killed mid-task | `acks_late` + `reject_on_worker_lost` → message redelivered; open transaction rolls back, row lock released | — |
| Crash after outbox commit, before dispatch was enqueued | Beat `reconcile` finds `PENDING`, unleased, older than `DISPATCH_SLA_SECONDS` | sweeps every `RECONCILE_INTERVAL_SECONDS` (30 s) |
| Crash during HTTP delivery | lease (`CRM_LEASE_SECONDS=30`) expires → reconcile re-enqueues → same delivery id | — |
| Lost qualification message (Redis restart, enqueue failure) | reconcile re-enqueues `INGESTED` leads older than the SLA; webhook still returns 202 because the lead is durable | — |

**Dead-letter / operator view**: poisoned leads stay in Postgres as `status = FAILED_PERMANENT` with `last_error` holding the call count and the validation errors. Find them with `GET /v1/leads?status=FAILED_PERMANENT` or `SELECT id, last_error FROM leads WHERE status='FAILED_PERMANENT'`. Failed deliveries are `DISPATCH_FAILED` with `outbox_events.last_error`, and are recovered by replay.

**Reconciliation safety**: the sweep only *enqueues*. Every task re-checks state (`status='INGESTED'` + `SKIP LOCKED`, or the atomic claim), so running it repeatedly or concurrently is harmless (tested by firing it 3 times: 1 CRM record, 3 attempts).

**Celery settings**: JSON-only serializer and `accept_content`, `acks_late`, `reject_on_worker_lost`, `prefetch_multiplier=1`, soft/hard limits of 60/90 s (above the 3 × 10 s worst-case LLM budget), results ignored. Payloads are two UUID strings.

## 7. Observability

`app/obs.py` emits one JSON object per line from FastAPI and Celery (Celery's root logger is not hijacked), with `timestamp, level, event, logger, correlation_id, tenant_id, lead_id` plus event fields. Stable event names: `webhook.accepted|duplicate|rejected|enqueue_failed`, `qualification.scored|skipped|transient_retry|failed_permanent`, `dispatch.pending|dispatched|failed|skipped`, `delivery.replay_requested`, `reconcile.completed`, `health.not_ready`. Only identifiers, counts and error classes are logged: no secrets, API keys, signatures, request bodies, emails or messages. httpx request logging is silenced because it logs full URLs.

`GET /health/ready` runs `SELECT 1` as the app role, Redis `PING` and Celery `control.ping` (≥1 worker reply) concurrently, each with a timeout. It returns 503 with the per-check map if any one fails.

## 8. Legacy audit: `app/services/legacy_processor.py`

The module was refactored in place and stays the ingestion and CRM-forwarding service: the webhook calls `process_legacy_lead_forward()` and the dispatcher calls `forward_to_crm()`. The compatibility return keys (`lead_id`, `external_lead_id`, `forwarded`) are kept. `forwarded` is now always `False`, because forwarding happens through the outbox, and `created` is new.

| # | Location | Defect (original code) | Impact | Correction | Evidence |
|---|---|---|---|---|---|
| L1 | `process_legacy_lead_forward`, CRM call | `requests.post(..., timeout=5)` inside `async def` | Blocks the event loop for up to 5 s per lead; under a burst every other request on that worker stalls, breaking the <50 ms edge | Removed from the request path. `forward_to_crm` is `async` with `httpx.AsyncClient` and runs in the worker | `test_legacy_module_no_longer_uses_blocking_requests`, `test_edge_latency_under_50ms` |
| L2 | existing-lead lookup | `select(Lead).where(Lead.external_lead_id == ...)` has **no tenant filter** | Tenant B posting Tenant A's external id finds A's lead and **overwrites A's name/email/message**: cross-tenant write and existence leak | Tenant-scoped insert inside `tenant_session` (RLS) with unique `(tenant_id, external_lead_id)` | `test_same_external_id_in_two_tenants_is_isolated` |
| L3 | lookup then `session.add` | Check-then-insert with no DB uniqueness (the starter model had none) | Concurrent duplicates all see "no row" and insert N leads → N LLM calls, N CRM records. With a constraint, the losers raise an unhandled `IntegrityError` (500) | `INSERT … ON CONFLICT DO NOTHING RETURNING id`, then read the winner. Only the inserter enqueues | `test_concurrent_legacy_ingest_creates_one_row` (20×), `test_concurrent_identical_webhooks[30/50]` |
| L4 | `else:` branch | Duplicate deliveries **overwrite** the stored lead | A replayed or forged-but-signed duplicate silently mutates an already-scored lead | Duplicates are a no-op returning the existing id | `test_duplicate_does_not_overwrite` |
| L5 | `lead.notes` after `commit()` | Lazy relationship load on an `AsyncSession` after commit | Raises `MissingGreenlet` / `DetachedInstanceError`: the function fails *after* the commit, so the caller sees an error for a lead that was saved | Relationship removed; notes are read with an explicit `select` inside the qualification transaction and put in the outbox payload | Code review against SQLAlchemy's asyncio rules (implicit lazy loads are unsupported; `expire_on_commit=True` expires `lead` on commit). Not reproduced against the original code. The replacement path runs in every pipeline test |
| L6 | outbound headers | No `X-Delivery-ID` | The supplied mock CRM rejects it with **400**, so legacy forwarding never worked. With a CRM that accepts it, retries create duplicates | Deterministic uuid5 delivery id on every attempt | `test_forward_reports_real_outcome_with_delivery_id`, `test_redelivery_with_same_delivery_id_creates_no_duplicate` |
| L7 | `except Exception: logger.warning(...)`, then `"forwarded": True` | Failure swallowed and reported as success; nothing durable records it | Leads are silently lost on any CRM 5xx or timeout (split-brain: DB says ingested, CRM never got it) | `forward_to_crm` returns `(delivered, retryable, error)`. The outbox records attempts and errors and retries or fails visibly | `test_forward_reports_real_outcome…`, `test_crm_503_storm_then_recovery_via_replay` |
| L8 | dual write | Commit, then synchronous HTTP, in one call | A crash between the commit and the POST loses the delivery with no way to recover | Transactional outbox + reconciliation | `test_crash_after_commit_before_delivery_is_reconciled`, `test_crash_during_delivery_expired_lease_is_recovered` |
| L9 | `target_crm_url = tenant.crm_webhook_url or settings.MOCK_CRM_URL` | Falls back to a global URL | A misconfigured tenant's leads (PII) are sent to a shared endpoint | No fallback: a missing CRM URL fails the delivery with a clear `last_error` | code review (`tasks.dispatch`) |
| L10 | `raise ValueError(f"Unknown tenant: {tenant_id}")`, `logger.warning(... %s, exc)` | Echoes identifiers and raw exception text (which may contain URLs) | Information disclosure in logs and errors | Unknown tenant → uniform 401 at the edge; logs carry only ids and error classes | `test_signature_verification` (unknown slug → 401) |
| L11 | module/session ownership | Ran without any tenant context; the caller's session had full table access | Isolation depended entirely on application code | Callers must pass a `tenant_session` (RLS context); the app role cannot bypass RLS | `test_raw_queries_without_tenant_context_see_nothing`, `test_app_role_cannot_bypass_rls` |

The starter's **mock LLM** returned malformed JSON on every 7th call globally. That made "exactly one LLM call" nondeterministic across a test run, so it is now opt-in (`MOCK_LLM_MALFORMED_EVERY`). Deterministic per-message triggers replace it.

## 9. Verification evidence

Run on 2026-12-05 from a fresh `.local/` with `python scripts/run_local.py --test -- -v -s -rs`. Windows 11, Python 3.14.4, pytest 9.2.0, PostgreSQL 15.20 (native), fakeredis 2.41 TCP server as broker, Celery worker `--pool=threads --concurrency=4`, Celery Beat, mock services. Docker was not available, so the Compose path was not executed in this build.

| Suite | Collected | Passed | Failed | Skipped | Errored |
|---|---|---|---|---|---|
| `tests/unit/test_core.py` (no services) | 19 | 19 | 0 | 0 | 0 |
| `tests/integration/test_webhook.py` | 10 | 10 | 0 | 0 | 0 |
| `tests/integration/test_isolation.py` | 9 | 9 | 0 | 0 | 0 |
| `tests/integration/test_pipeline.py` | 15 | 15 | 0 | 0 | 0 |
| `tests/integration/test_legacy.py` | 6 | 6 | 0 | 0 | 0 |
| **Total** | **59** | **59** | **0** | **0** | **0** |

No tests are skipped. Measurements printed by the suite in the same run:
- 30 identical concurrent webhooks (`asyncio.gather`): 533 ms total, 1 × 202 + 29 × 200, 1 lead row, 1 LLM call, 1 CRM record.
- 50 identical concurrent webhooks: 505 ms total, 1 × 202 + 49 × 200, same single-row/single-call/single-record result.
- Edge latency over 30 sequential signed webhooks (client-side, includes DB insert + broker publish): p50 6.3 ms, p95 14.5 ms, max 15.1 ms.
- Worker: 134 tasks, mean 0.26 s. The only ERROR log lines were the two expected `qualification.failed_permanent` events from the poisoned-LLM tests.

Two earlier native runs each failed one test (`test_correlation_id_propagates_to_worker_and_crm`, 58/59). The cause was a real performance defect: a new TLS context per outbound HTTP client. See AI_WORKFLOW.md D7. The 59/59 run above is after the fix.

Evidence classes: unit tests use no services, and `test_llm_correction_*` stubs the LLM transport. Integration tests use live PostgreSQL, the broker, the Celery worker and the mock services over HTTP; nothing is mocked in-process. The broker here is fakeredis, not real Redis. The four crash-recovery and lease tests start from synthetic database state (`insert_scored_lead`); the worker, broker and CRM they then exercise are real. Nothing here covers a real LLM provider or a real CRM.

## 10. Known limitations and trade-offs

- The qualification transaction holds a row lock during the LLM call (≤ 3 × 10 s). This keeps exactly-once LLM calls simple; the cost is one open transaction per in-flight lead.
- Reconciliation iterates tenants one at a time; fine for tens or hundreds of tenants, not thousands.
- A task that always hits its hard time limit will be re-enqueued by reconciliation indefinitely; there is no per-lead sweep counter.
- `webhook_secret` is stored in plaintext in `tenants` because it is needed for HMAC; production would hold a KMS reference. API keys are stored only as SHA-256.
- A 409 from the CRM is taken to mean "already have this delivery id", which matches the supplied mock's contract.
- `LLM_PROVIDER=openai` is implemented but untested here; there is no network access or key in the test path.
- `mock_services` hosts both the mock LLM and the mock CRM, as supplied.
- The no-Docker runner uses fakeredis as the broker. It is fine for tests and development, but it is in-memory and not a production Redis.
