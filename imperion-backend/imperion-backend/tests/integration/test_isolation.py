"""Docker integration: tenant isolation through the API and raw PostgreSQL RLS."""
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.db import tenant_session
from app.tasks import qualify
from tests.helpers import lead_body, lead_state, post_lead, wait_for_status

pytestmark = pytest.mark.integration


@pytest.fixture
async def two_leads(client, owner_db, tenant, tenant_b):
    a = (await post_lead(client, tenant, lead_body())).json()["lead_id"]
    b = (await post_lead(client, tenant_b, lead_body())).json()["lead_id"]
    await wait_for_status(owner_db, a)
    await wait_for_status(owner_db, b)
    return a, b


@pytest.fixture
async def app_db():
    """The application's own role (NOSUPERUSER, NOBYPASSRLS)."""
    engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    yield engine
    await engine.dispose()


async def test_api_cross_tenant_access_is_404(client, tenant, tenant_b, two_leads):
    a, b = two_leads
    hdr_a = {"X-API-Key": tenant["api_key"]}
    listed = {i["id"] for i in (await client.get("/v1/leads", headers=hdr_a)).json()["items"]}
    assert listed == {a}
    assert (await client.get(f"/v1/leads/{b}", headers=hdr_a)).status_code == 404
    assert (await client.post(f"/v1/leads/{b}/replay", headers=hdr_a)).status_code == 404
    assert (await client.get(f"/v1/leads/{a}", headers=hdr_a)).status_code == 200
    assert (await client.get(f"/v1/leads/{b}", headers={"X-API-Key": tenant_b["api_key"]})).status_code == 200


async def test_api_requires_valid_key(client, two_leads):
    assert (await client.get("/v1/leads")).status_code == 401
    assert (await client.get("/v1/leads", headers={"X-API-Key": "nope"})).status_code == 401


async def test_list_filters(client, tenant, two_leads):
    hdr = {"X-API-Key": tenant["api_key"]}
    assert len((await client.get("/v1/leads?tier=HOT&status=DISPATCHED", headers=hdr)).json()["items"]) == 1
    assert (await client.get("/v1/leads?tier=COLD", headers=hdr)).json()["items"] == []
    for bad in ("bogus", "XDISPATCHEDX", "DISPATCHED;"):  # filter values are anchored enums
        assert (await client.get(f"/v1/leads?status={bad}", headers=hdr)).status_code == 422


async def test_app_role_cannot_bypass_rls(app_db):
    async with app_db.connect() as conn:
        row = (await conn.execute(text(
            "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"))).one()
    assert tuple(row) == (False, False)


async def test_raw_queries_without_tenant_context_see_nothing(app_db, two_leads):
    async with app_db.connect() as conn:
        for table in ("tenants", "leads", "qualification_results", "outbox_events", "lead_notes"):
            assert (await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar() == 0, table


async def test_raw_insert_without_or_with_wrong_tenant_context_is_denied(app_db, tenant, tenant_b):
    insert = text("INSERT INTO leads (id, tenant_id, external_lead_id, name, company, email, message, "
                  "source, raw_payload, status) VALUES (gen_random_uuid(), :t, 'x', 'n', '', 'e', '', "
                  "'{}', '{}', 'INGESTED')")
    with pytest.raises(DBAPIError, match="row-level security"):
        async with app_db.begin() as conn:
            await conn.execute(insert, {"t": tenant["id"]})
    with pytest.raises(DBAPIError, match="row-level security"):
        async with app_db.begin() as conn:
            await conn.execute(text(f"SET LOCAL app.current_tenant_id = '{tenant['id']}'"))
            await conn.execute(insert, {"t": tenant_b["id"]})


async def test_tenant_context_sees_only_own_rows(app_db, tenant, two_leads):
    a, b = two_leads
    async with app_db.begin() as conn:
        await conn.execute(text(f"SET LOCAL app.current_tenant_id = '{tenant['id']}'"))
        ids = {str(i) for i in (await conn.execute(text("SELECT id FROM leads"))).scalars()}
        tenants = (await conn.execute(text("SELECT count(*) FROM tenants"))).scalar()
    assert ids == {a} and tenants == 1


async def test_pooled_connection_does_not_leak_tenant_context(tenant, two_leads):
    engine = create_async_engine(settings.DATABASE_URL, pool_size=1, max_overflow=0)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f"SET LOCAL app.current_tenant_id = '{tenant['id']}'"))
            pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar()
            assert (await conn.execute(text("SELECT count(*) FROM leads"))).scalar() == 1
        async with engine.connect() as conn:  # same pooled backend, next checkout
            assert (await conn.execute(text("SELECT pg_backend_pid()"))).scalar() == pid
            assert (await conn.execute(text("SELECT current_setting('app.current_tenant_id', true)"))).scalar() in ("", None)
            assert (await conn.execute(text("SELECT count(*) FROM leads"))).scalar() == 0
    finally:
        await engine.dispose()


async def test_worker_code_with_wrong_tenant_cannot_touch_other_tenant(owner_db, tenant, tenant_b):
    """Worker tasks receive tenant_id explicitly; a mismatched tenant sees no row under RLS."""
    from tests.helpers import insert_scored_lead
    lead_id, _, _ = await insert_scored_lead(owner_db, tenant_b, lead_status="INGESTED", with_outbox=False)
    assert await qualify(str(tenant["id"]), str(lead_id)) == (None, None)
    assert (await lead_state(owner_db, lead_id))["status"] == "INGESTED"
    async with tenant_session(tenant["id"]) as s:
        assert (await s.execute(text("SELECT count(*) FROM leads WHERE id = :l"), {"l": lead_id})).scalar() == 0
