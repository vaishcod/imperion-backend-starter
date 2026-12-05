import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from typing import Any

from sqlalchemy import text

from app.config import settings

API_URL = os.getenv("TEST_API_URL", "http://localhost:8000")
MOCKS_URL = settings.MOCK_CRM_URL.split("/mock-crm")[0]
FINAL = {"DISPATCHED", "DISPATCH_FAILED", "FAILED_PERMANENT"}


async def create_tenant(owner_db, crm_url: str | None = settings.MOCK_CRM_URL) -> dict[str, Any]:
    t = {"id": uuid.uuid4(), "slug": f"t-{uuid.uuid4().hex[:12]}",
         "secret": uuid.uuid4().hex, "api_key": uuid.uuid4().hex}
    async with owner_db.begin() as conn:
        await conn.execute(text(
            "INSERT INTO tenants (id, slug, name, webhook_secret, api_key_hash, crm_webhook_url) "
            "VALUES (:id, :slug, :slug, :secret, :h, :url)"),
            {**t, "h": hashlib.sha256(t["api_key"].encode()).hexdigest(), "url": crm_url})
    return t


def sign(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def lead_body(**fields: Any) -> bytes:
    data = {"external_lead_id": f"ext-{uuid.uuid4().hex[:10]}", "name": "Test Lead",
            "company": "Example Co", "email": "lead@example.test",
            "message": "Need pricing and a demo", "source": {"channel": "pytest"}}
    return json.dumps(data | fields).encode()


async def post_lead(client, tenant, body: bytes, **headers: str):
    return await client.post(
        f"/v1/webhooks/{tenant['slug']}/leads", content=body,
        headers={"Content-Type": "application/json",
                 "X-Imperion-Signature": sign(tenant["secret"], body), **headers})


async def lead_state(owner_db, lead_id) -> dict[str, Any]:
    async with owner_db.connect() as conn:
        row = (await conn.execute(text(
            "SELECT l.status, l.last_error, l.correlation_id, o.status AS outbox_status, o.attempts, "
            "o.delivery_id, o.id AS outbox_id FROM leads l LEFT JOIN outbox_events o ON o.lead_id = l.id "
            "WHERE l.id = :id"), {"id": str(lead_id)})).mappings().one()
    return dict(row)


async def wait_for_status(owner_db, lead_id, statuses=FINAL, timeout: float = 45) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        state = await lead_state(owner_db, lead_id)
        if state["status"] in statuses:
            return state
        assert time.monotonic() < deadline, f"lead {lead_id} stuck in {state}"
        await asyncio.sleep(0.2)


async def llm_calls(mocks, lead_id) -> int:
    return (await mocks.get(f"/mock-llm/stats/{lead_id}")).json()["calls"]


async def crm_delivery(mocks, delivery_id) -> dict[str, Any]:
    return (await mocks.get(f"/mock-crm/deliveries/{delivery_id}")).json()


async def insert_scored_lead(owner_db, tenant, lead_status: str = "SCORED", with_outbox: bool = True,
                             **outbox: Any):
    """Synthetic fixture: the DB state a worker leaves if it dies after committing the outbox row.

    locked_until is seconds relative to now (negative = expired lease, None = never leased).
    """
    from app.tasks import delivery_id_for

    lead_id, outbox_id = uuid.uuid4(), uuid.uuid4()
    delivery_id = delivery_id_for(tenant["id"], lead_id)
    ob = {"attempts": 0, "locked_until": None, "age_seconds": 3600} | outbox
    async with owner_db.begin() as conn:
        await conn.execute(text(
            "INSERT INTO leads (id, tenant_id, external_lead_id, name, company, email, message, source, "
            "raw_payload, status, correlation_id, updated_at) VALUES (:id, :t, :ext, 'Synthetic', 'Co', "
            "'s@example.test', 'pricing', '{}', '{}', :st, 'synthetic-cid', now() - interval '1 hour')"),
            {"id": lead_id, "t": tenant["id"], "ext": f"syn-{lead_id.hex[:8]}", "st": lead_status})
        if not with_outbox:
            return lead_id, None, None
        await conn.execute(text(
            "INSERT INTO qualification_results (id, tenant_id, lead_id, score, tier, intent_category, "
            "reasoning, llm_attempts) VALUES (:id, :t, :l, 85, 'HOT', 'demo', 'synthetic', 1)"),
            {"id": uuid.uuid4(), "t": tenant["id"], "l": lead_id})
        await conn.execute(text(
            "INSERT INTO outbox_events (id, tenant_id, lead_id, delivery_id, payload, status, attempts, "
            "locked_until, last_attempt_at, created_at) VALUES (:id, :t, :l, :d, CAST(:p AS jsonb), "
            "'PENDING', :a, now() + make_interval(secs => :lu), "
            "CASE WHEN :a > 0 THEN now() - make_interval(secs => :age) END, now() - make_interval(secs => :age))"),
            {"id": outbox_id, "t": tenant["id"], "l": lead_id, "d": delivery_id,
             "p": json.dumps({"lead_id": str(lead_id), "synthetic": True}), "a": ob["attempts"],
             "lu": ob["locked_until"], "age": ob["age_seconds"]})
    return lead_id, outbox_id, delivery_id
