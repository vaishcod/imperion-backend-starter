"""Docker integration: AI qualification, outbox delivery, chaos and crash recovery."""
import asyncio

import pytest
from sqlalchemy import text

from app.config import settings
from app.obs import bind, current
from app.tasks import celery, claim, dispatch, find_stale, reconcile
from tests.helpers import (crm_delivery, insert_scored_lead, lead_body, lead_state, llm_calls, post_lead,
                           wait_for_status)

pytestmark = pytest.mark.integration


async def ingest(client, owner_db, tenant, message: str):
    lead_id = (await post_lead(client, tenant, lead_body(message=message))).json()["lead_id"]
    return lead_id, await wait_for_status(owner_db, lead_id)


@pytest.mark.parametrize("message,tier", [
    ("Urgent: need pricing and a demo for 200 seats", "HOT"),
    ("Interested, evaluating options for next quarter", "WARM"),
    ("Just saying hello", "COLD"),
])
async def test_qualification_tiers(client, mocks, owner_db, tenant, message, tier):
    lead_id, state = await ingest(client, owner_db, tenant, message)
    assert state["status"] == "DISPATCHED"
    q = (await client.get(f"/v1/leads/{lead_id}", headers={"X-API-Key": tenant["api_key"]})).json()["qualification"]
    assert q["tier"] == tier and 0 <= q["score"] <= 100 and len(q["reasoning"]) <= 250 and q["intent_category"]
    assert await llm_calls(mocks, lead_id) == 1


async def test_malformed_llm_output_is_corrected(client, mocks, owner_db, tenant):
    lead_id, state = await ingest(client, owner_db, tenant, "pricing please TRIGGER_MALFORMED_ONCE")
    assert state["status"] == "DISPATCHED"
    assert await llm_calls(mocks, lead_id) == 2


@pytest.mark.parametrize("trigger,expect", [
    ("TRIGGER_MALFORMED_JSON", "json"),
    ("TRIGGER_SCHEMA_INVALID", "score"),
])
async def test_poisoned_llm_output_fails_permanently_after_bounded_retries(client, mocks, owner_db, tenant,
                                                                          trigger, expect):
    lead_id, state = await ingest(client, owner_db, tenant, trigger)
    assert state["status"] == "FAILED_PERMANENT"
    assert await llm_calls(mocks, lead_id) == 1 + settings.LLM_MAX_CORRECTIONS == 3
    assert "3 LLM call(s)" in state["last_error"] and expect in state["last_error"].lower()
    assert state["outbox_status"] is None  # nothing is dispatched for a poisoned lead
    failed = (await client.get("/v1/leads?status=FAILED_PERMANENT",
                               headers={"X-API-Key": tenant["api_key"]})).json()["items"]
    assert [i["id"] for i in failed] == [lead_id]  # operator view of the dead-letter set


async def test_transient_llm_failure_is_retried(client, mocks, owner_db, tenant):
    lead_id, state = await ingest(client, owner_db, tenant, "pricing TRIGGER_LLM_503_ONCE")
    assert state["status"] == "DISPATCHED"
    assert await llm_calls(mocks, lead_id) == 2


async def test_crm_503_storm_then_recovery_via_replay(client, mocks, owner_db, tenant):
    await mocks.post("/mock-crm/outage", json={"enabled": True})
    try:
        lead_id, state = await ingest(client, owner_db, tenant, "pricing during outage")
        assert state["status"] == "DISPATCH_FAILED"
        assert state["outbox_status"] == "FAILED" and state["attempts"] == settings.CRM_MAX_ATTEMPTS
    finally:
        await mocks.post("/mock-crm/outage", json={"enabled": False})
    hdr = {"X-API-Key": tenant["api_key"]}
    replay = await client.post(f"/v1/leads/{lead_id}/replay", headers=hdr)
    assert replay.status_code == 202 and replay.json()["delivery_id"] == str(state["delivery_id"])
    state = await wait_for_status(owner_db, lead_id, {"DISPATCHED"})
    delivery = await crm_delivery(mocks, state["delivery_id"])
    assert delivery["synced"] == 1
    assert (await client.post(f"/v1/leads/{lead_id}/replay", headers=hdr)).status_code == 409


async def test_crash_after_commit_before_delivery_is_reconciled(mocks, owner_db, tenant):
    lead_id, outbox_id, delivery_id = await insert_scored_lead(owner_db, tenant)
    assert ("dispatch", tenant["id"], outbox_id) in await find_stale()
    celery.send_task("reconcile")
    state = await wait_for_status(owner_db, lead_id, {"DISPATCHED"})
    assert state["attempts"] == 3  # mock CRM: 503, 503, 200
    assert (await crm_delivery(mocks, delivery_id))["synced"] == 1


async def test_crash_during_delivery_expired_lease_is_recovered(mocks, owner_db, tenant):
    lead_id, outbox_id, delivery_id = await insert_scored_lead(
        owner_db, tenant, lead_status="DISPATCH_PENDING", attempts=1,
        locked_until=-60)
    assert ("dispatch", tenant["id"], outbox_id) in await find_stale()
    celery.send_task("reconcile")
    state = await wait_for_status(owner_db, lead_id, {"DISPATCHED"})
    assert state["attempts"] == 4
    assert (await crm_delivery(mocks, delivery_id))["synced"] == 1


async def test_active_lease_is_not_stolen(owner_db, tenant):
    _, outbox_id, _ = await insert_scored_lead(
        owner_db, tenant, attempts=1, locked_until=600)
    assert ("dispatch", tenant["id"], outbox_id) not in await find_stale()
    assert await claim(str(tenant["id"]), str(outbox_id)) is None


async def test_concurrent_claims_dispatch_once(owner_db, tenant):
    _, outbox_id, _ = await insert_scored_lead(owner_db, tenant, age_seconds=1)
    results = await asyncio.gather(*[claim(str(tenant["id"]), str(outbox_id)) for _ in range(10)])
    assert sum(r is not None for r in results) == 1
    async with owner_db.connect() as conn:
        assert (await conn.execute(text("SELECT attempts FROM outbox_events WHERE id = :i"),
                                   {"i": outbox_id})).scalar() == 1


async def test_redelivery_with_same_delivery_id_creates_no_duplicate(client, mocks, owner_db, tenant):
    lead_id, state = await ingest(client, owner_db, tenant, "pricing")
    assert state["status"] == "DISPATCHED"
    # Simulate a worker that delivered but crashed before recording DISPATCHED.
    async with owner_db.begin() as conn:
        await conn.execute(text("UPDATE outbox_events SET status = 'PENDING' WHERE id = :i"),
                           {"i": state["outbox_id"]})
    assert await dispatch(str(tenant["id"]), str(state["outbox_id"])) == "DISPATCHED"
    delivery = await crm_delivery(mocks, state["delivery_id"])
    assert delivery["requests"] == 4 and delivery["synced"] == 1  # CRM answered 409 duplicate
    assert (await lead_state(owner_db, lead_id))["status"] == "DISPATCHED"


async def test_reconcile_is_safe_to_repeat(mocks, owner_db, tenant):
    lead_id, _, delivery_id = await insert_scored_lead(owner_db, tenant)
    for _ in range(3):
        celery.send_task("reconcile")
    await wait_for_status(owner_db, lead_id, {"DISPATCHED"})
    await asyncio.sleep(1)
    assert (await crm_delivery(mocks, delivery_id))["synced"] == 1
    assert (await lead_state(owner_db, lead_id))["attempts"] == 3


def test_reconcile_does_not_inherit_previous_task_log_context():
    bind(correlation_id="previous-task", tenant_id="previous-tenant", lead_id="previous-lead")
    reconcile.run()
    assert current("tenant_id") is None and current("lead_id") is None
    assert current("correlation_id").startswith("reconcile-")
