"""Idempotently seed the local demo tenant (runs as the schema owner, local only)."""
import asyncio
import hashlib

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.models import Tenant


async def main() -> None:
    engine = create_async_engine(settings.MIGRATION_DATABASE_URL)
    values = {
        "slug": settings.DEMO_TENANT_SLUG,
        "name": f"{settings.DEMO_TENANT_SLUG} (demo)",
        "webhook_secret": settings.DEMO_WEBHOOK_SECRET,
        "api_key_hash": hashlib.sha256(settings.DEMO_API_KEY.encode()).hexdigest(),
        "crm_webhook_url": settings.MOCK_CRM_URL,
    }
    async with engine.begin() as conn:
        await conn.execute(insert(Tenant).values(**values)
                           .on_conflict_do_update(index_elements=["slug"], set_=values))
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
