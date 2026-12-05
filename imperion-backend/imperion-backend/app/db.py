from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings

# Celery tasks each run in a fresh event loop, so pooled asyncpg connections
# (bound to a loop) must not be reused there.
engine = create_async_engine(
    settings.DATABASE_URL, **({"poolclass": NullPool} if settings.DB_NULLPOOL else {})
)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


@asynccontextmanager
async def tenant_session(tenant_id: UUID | str) -> AsyncIterator[AsyncSession]:
    """One transaction with RLS tenant context set via SET LOCAL.

    SET LOCAL is discarded at COMMIT/ROLLBACK, so a pooled connection never
    carries a previous tenant's context into the next checkout.
    """
    tid = UUID(str(tenant_id))  # strict UUID parse => safe to inline below
    async with SessionLocal() as session, session.begin():
        await session.execute(text(f"SET LOCAL app.current_tenant_id = '{tid}'"))
        yield session


async def tenant_by_slug(slug: str) -> tuple[UUID, str] | None:
    """(tenant_id, webhook_secret) via SECURITY DEFINER lookup; tenants table stays RLS-protected."""
    async with SessionLocal() as s:
        row = (await s.execute(text("SELECT * FROM app_tenant_by_slug(:s)"), {"s": slug})).first()
    return (row[0], row[1]) if row else None


async def tenant_by_api_key_hash(key_hash: str) -> UUID | None:
    async with SessionLocal() as s:
        return (await s.execute(text("SELECT app_tenant_by_api_key(:h)"), {"h": key_hash})).scalar()


async def all_tenant_ids() -> list[UUID]:
    async with SessionLocal() as s:
        return list((await s.execute(text("SELECT * FROM app_tenant_ids()"))).scalars())
