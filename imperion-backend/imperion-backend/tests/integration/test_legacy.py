"""Docker integration: corrected behaviour of app/services/legacy_processor.py."""
import asyncio
import inspect
import uuid

import pytest
from sqlalchemy import text

from app.config import settings
from app.db import tenant_session
from app.services import legacy_processor
from app.services.legacy_processor import forward_to_crm, process_legacy_lead_forward
from tests.helpers import crm_delivery

pytestmark = pytest.mark.integration

PAYLOAD = {"external_lead_id": "legacy-1", "email": "a@example.test", "name": "Original", "message": "hi"}


async def ingest(tenant_id, payload, key=None):
    async with tenant_session(tenant_id) as s:
        return await process_legacy_lead_forward(s, tenant_id, payload, "cid", key)


async def test_concurrent_legacy_ingest_creates_one_row(owner_db, tenant):
    results = await asyncio.gather(*[ingest(tenant["id"], PAYLOAD) for _ in range(20)])
    assert sum(r["created"] for r in results) == 1
    assert len({r["lead_id"] for r in results}) == 1


async def test_same_external_id_in_two_tenants_is_isolated(owner_db, tenant, tenant_b):
    a = await ingest(tenant["id"], PAYLOAD)
    b = await ingest(tenant_b["id"], PAYLOAD | {"name": "Attacker overwrite"})
    assert a["created"] and b["created"] and a["lead_id"] != b["lead_id"]
    async with owner_db.connect() as conn:
        name = (await conn.execute(text("SELECT name FROM leads WHERE id = :i"), {"i": a["lead_id"]})).scalar()
    assert name == "Original"


async def test_duplicate_does_not_overwrite(owner_db, tenant):
    first = await ingest(tenant["id"], PAYLOAD)
    dup = await ingest(tenant["id"], PAYLOAD | {"email": "changed@example.test"})
    assert not dup["created"] and dup["lead_id"] == first["lead_id"]
    async with owner_db.connect() as conn:
        email = (await conn.execute(text("SELECT email FROM leads WHERE id = :i"), {"i": first["lead_id"]})).scalar()
    assert email == "a@example.test"


def test_legacy_module_no_longer_uses_blocking_requests():
    assert inspect.iscoroutinefunction(forward_to_crm)
    assert not hasattr(legacy_processor, "requests")


async def test_forward_reports_real_outcome_with_delivery_id(mocks):
    delivery_id = uuid.uuid4()
    outcomes = [await forward_to_crm(settings.MOCK_CRM_URL, {"lead_id": "x"}, delivery_id, "cid-legacy")
                for _ in range(3)]
    assert [o[:2] for o in outcomes] == [(False, True), (False, True), (True, False)]
    assert "503" in outcomes[0][2]
    record = await crm_delivery(mocks, delivery_id)
    assert record["synced"] == 1 and record["correlation_ids"] == ["cid-legacy"] * 3


async def test_forward_transport_error_is_retryable_not_raised():
    delivered, retryable, error = await forward_to_crm("http://127.0.0.1:1/crm", {}, uuid.uuid4(), None)
    assert (delivered, retryable) == (False, True) and "transport" in error
