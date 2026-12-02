
import hashlib
import hmac
import json
import logging
import uuid
import asyncio

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from redis.asyncio import Redis

from app.config import settings
from app.database import AsyncSessionLocal, engine, set_tenant_context
from app.models import Tenant, Lead
from app.schemas import LeadWebhook
from app.celery_app import celery_app
from app.tasks import qualify_lead


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="1.0.0",
)


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get(
        "X-Correlation-ID",
        str(uuid.uuid4()),
    )
    request.state.correlation_id = correlation_id

    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/health/ready")
async def readiness():
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

        redis = Redis.from_url(settings.REDIS_URL)
        try:
            await redis.ping()
        finally:
            await redis.aclose()

        worker_status = await asyncio.to_thread(
            lambda: celery_app.control.inspect(timeout=2).ping()
        )

        if not worker_status:
            raise RuntimeError("No Celery worker responding")

        return {
            "status": "ready",
            "database": "connected",
            "redis": "connected",
            "worker": "responsive",
        }

    except Exception as exc:
        logger.exception("Readiness check failed")
        raise HTTPException(
            status_code=503,
            detail=f"Service not ready: {str(exc)}",
        )


@app.post("/v1/webhooks/{tenant_slug}/leads")
async def ingest_lead(
    tenant_slug: str,
    request: Request,
    x_webhook_signature: str = Header(default=""),
    x_idempotency_key: str = Header(default=""),
):
    # 1. Validate required idempotency key.
    if not x_idempotency_key.strip():
        raise HTTPException(
            status_code=400,
            detail="X-Idempotency-Key is required",
        )

    # 2. Read raw body for HMAC verification.
    raw_body = await request.body()

    # 3. Find active tenant.
    async with AsyncSessionLocal() as session:
        tenant = await session.scalar(
            select(Tenant).where(
                Tenant.slug == tenant_slug,
                Tenant.is_active.is_(True),
            )
        )

        if not tenant:
            raise HTTPException(
                status_code=404,
                detail="Tenant not found",
            )

        tenant_id = tenant.id
        secret = tenant.webhook_secret

    # 4. Verify webhook signature.
    supplied_signature = x_webhook_signature.removeprefix("sha256=")

    expected_signature = hmac.new(
        secret.encode(),
        raw_body,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(
        expected_signature,
        supplied_signature,
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid webhook signature",
        )

    # 5. Validate payload.
    try:
        payload = LeadWebhook.model_validate_json(raw_body)
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail="Invalid lead payload",
        ) from exc

    # This API version uses external_lead_id as the idempotency identity.
    # The database unique constraint protects concurrent duplicate requests.
    if x_idempotency_key.strip() != payload.external_lead_id:
        raise HTTPException(
            status_code=400,
            detail=(
                "X-Idempotency-Key must match external_lead_id "
                "in this API version"
            ),
        )

    correlation_id = request.state.correlation_id

    lead_id = None
    duplicate = False
    should_enqueue = False

    # 6. Insert lead inside tenant-scoped transaction.
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)

                lead = await session.scalar(
                    select(Lead).where(
                        Lead.tenant_id == tenant_id,
                        Lead.external_lead_id == payload.external_lead_id,
                    )
                )

                if lead:
                    lead_id = lead.id
                    duplicate = True

                else:
                    lead = Lead(
                        tenant_id=tenant_id,
                        external_lead_id=payload.external_lead_id,
                        name=payload.name,
                        email=str(payload.email),
                        company=payload.company,
                        message=payload.message,
                        raw_payload=json.loads(raw_body),
                        status="INGESTED",
                    )

                    session.add(lead)
                    await session.flush()

                    lead_id = lead.id
                    should_enqueue = True

    except IntegrityError:
        # Another concurrent request inserted the same lead.
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)

                lead = await session.scalar(
                    select(Lead).where(
                        Lead.tenant_id == tenant_id,
                        Lead.external_lead_id == payload.external_lead_id,
                    )
                )

                if not lead:
                    raise HTTPException(
                        status_code=409,
                        detail="Concurrent ingestion conflict",
                    )

                lead_id = lead.id
                duplicate = True
                should_enqueue = False

    # 7. Only the request that created the lead enqueues qualification.
    if should_enqueue:
        qualify_lead.delay(
            str(tenant_id),
            str(lead_id),
            correlation_id,
        )

    # 8. Structured application log.
    logger.info(
        "lead_ingested",
        extra={
            "correlation_id": correlation_id,
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "duplicate": duplicate,
            "qualification_enqueued": should_enqueue,
        },
    )

    # 9. Return response.
    return JSONResponse(
        status_code=200 if duplicate else 202,
        content={
            "lead_id": str(lead_id),
            "status": "accepted",
            "duplicate": duplicate,
            "qualification_enqueued": should_enqueue,
            "correlation_id": correlation_id,
        },
    )
