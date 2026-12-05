import os

# Each pytest-asyncio test has its own event loop: never share pooled asyncpg connections.
os.environ.setdefault("DB_NULLPOOL", "true")

import httpx  # noqa: E402
import pytest  # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine  # noqa: E402
from sqlalchemy.pool import NullPool  # noqa: E402

from app.config import settings  # noqa: E402
from tests.helpers import API_URL, MOCKS_URL, create_tenant  # noqa: E402


@pytest.fixture
async def owner_db():
    """Schema-owner engine: test setup and assertions only, never used by the app."""
    engine = create_async_engine(settings.MIGRATION_DATABASE_URL, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest.fixture
async def client():
    async with httpx.AsyncClient(base_url=API_URL, timeout=30) as c:
        yield c


@pytest.fixture
async def mocks():
    async with httpx.AsyncClient(base_url=MOCKS_URL, timeout=10) as c:
        yield c


@pytest.fixture
async def tenant(owner_db):
    return await create_tenant(owner_db)


@pytest.fixture
async def tenant_b(owner_db):
    return await create_tenant(owner_db)


@pytest.fixture(scope="session", autouse=True)
def stack_ready(request):
    """Integration tests start only once /health/ready (DB, Redis, worker) is green."""
    if not any(item.get_closest_marker("integration") for item in request.session.items):
        return
    import time
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{API_URL}/health/ready", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    pytest.fail("stack not ready after 90 s: check `docker compose ps` and worker logs")
