"""Docker integration: webhook edge, idempotency, latency, correlation, readiness."""
import asyncio
import statistics
import time

import pytest
from sqlalchemy import text

from app.main import _ok, check_redis
from tests.helpers import crm_delivery, lead_body, llm_calls, post_lead, sign, wait_for_status

pytestmark = pytest.mark.integration


async def count_leads(owner_db, tenant) -> int:
    async with owner_db.connect() as conn:
        return (await conn.execute(text("SELECT count(*) FROM leads WHERE tenant_id = :t"),
                                   {"t": tenant["id"]})).scalar()


async def test_signature_verification(client, owner_db, tenant, tenant_b):
    body = lead_body()
    url = f"/v1/webhooks/{tenant['slug']}/leads"
    cases = {
        "missing": {},
        "wrong": {"X-Imperion-Signature": "sha256=" + "0" * 64},
        "other_tenant_secret": {"X-Imperion-Signature": sign(tenant_b["secret"], body)},
        "tampered_body": {"X-Imperion-Signature": sign(tenant["secret"], body + b" ")},
    }
    for name, headers in cases.items():
        resp = await client.post(url, content=body, headers=headers)
        assert resp.status_code == 401, name
    unknown = await client.post("/v1/webhooks/no-such-tenant/leads", content=body,
                                headers={"X-Imperion-Signature": sign(tenant["secret"], body)})
    assert unknown.status_code == 401
    assert await count_leads(owner_db, tenant) == 0

    ok = await post_lead(client, tenant, body)
    assert ok.status_code == 202
    assert await count_leads(owner_db, tenant) == 1


async def test_invalid_payload_is_422_after_valid_signature(client, tenant):
    resp = await post_lead(client, tenant, b'{"email": "no-external-id@example.test"}')
    assert resp.status_code == 422


@pytest.mark.parametrize("burst", [30, 50])  # 30: required test; 50: brief's "50 within 200 ms"
async def test_concurrent_identical_webhooks(client, mocks, owner_db, tenant, burst):
    body = lead_body()
    started = time.perf_counter()
    responses = await asyncio.gather(*[
        post_lead(client, tenant, body, **{"X-Idempotency-Key": "burst-1"}) for _ in range(burst)])
    elapsed_ms = (time.perf_counter() - started) * 1000
    codes = [r.status_code for r in responses]
    print(f"\n{burst}-request burst completed in {elapsed_ms:.0f} ms; 202={codes.count(202)} 200={codes.count(200)}")

    # Only the request that inserted the row enqueues qualification (the 202).
    assert codes.count(202) == 1 and codes.count(200) == burst - 1
    lead_ids = {r.json()["lead_id"] for r in responses}
    assert len(lead_ids) == 1
    assert await count_leads(owner_db, tenant) == 1

    lead_id = lead_ids.pop()
    state = await wait_for_status(owner_db, lead_id)
    assert state["status"] == "DISPATCHED"
    assert await llm_calls(mocks, lead_id) == 1  # exactly one LLM call
    delivery = await crm_delivery(mocks, state["delivery_id"])
    assert delivery["synced"] == 1  # exactly one CRM record created
    async with owner_db.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM outbox_events WHERE lead_id = :l"),
                                   {"l": lead_id})).scalar() == 1


async def test_idempotency_key_dedupes_different_external_ids(client, owner_db, tenant):
    first = await post_lead(client, tenant, lead_body(), **{"X-Idempotency-Key": "key-1"})
    second = await post_lead(client, tenant, lead_body(), **{"X-Idempotency-Key": "key-1"})
    assert (first.status_code, second.status_code) == (202, 200)
    assert first.json()["lead_id"] == second.json()["lead_id"]
    assert await count_leads(owner_db, tenant) == 1


async def test_edge_latency_under_50ms(client, tenant):
    await post_lead(client, tenant, lead_body())  # warm-up
    timings = []
    for _ in range(30):
        body = lead_body()
        started = time.perf_counter()
        resp = await post_lead(client, tenant, body)
        timings.append((time.perf_counter() - started) * 1000)
        assert resp.status_code == 202
    p50 = statistics.median(timings)
    p95 = statistics.quantiles(timings, n=20)[18]
    print(f"\nwebhook edge latency over 30 sequential requests: p50={p50:.1f} ms p95={p95:.1f} ms max={max(timings):.1f} ms")
    assert p50 < 50


async def test_correlation_id_propagates_to_worker_and_crm(client, mocks, owner_db, tenant):
    resp = await post_lead(client, tenant, lead_body(), **{"X-Correlation-ID": "corr-e2e-123"})
    assert resp.headers["X-Correlation-ID"] == "corr-e2e-123"
    state = await wait_for_status(owner_db, resp.json()["lead_id"])
    assert state["status"] == "DISPATCHED" and state["correlation_id"] == "corr-e2e-123"
    delivery = await crm_delivery(mocks, state["delivery_id"])
    assert delivery["correlation_ids"] and set(delivery["correlation_ids"]) == {"corr-e2e-123"}


async def test_unsafe_correlation_id_is_replaced(client, tenant):
    resp = await post_lead(client, tenant, lead_body(), **{"X-Correlation-ID": 'bad"id\\n{}'})
    assert resp.headers["X-Correlation-ID"] != 'bad"id\\n{}'


async def test_readiness_checks_dependencies(client):
    resp = await client.get("/health/ready")
    assert resp.status_code == 200
    assert resp.json()["checks"] == {"postgres": True, "redis": True, "celery_worker": True}


async def test_readiness_check_fails_closed():
    assert await _ok(check_redis("redis://127.0.0.1:1/0")) is False
