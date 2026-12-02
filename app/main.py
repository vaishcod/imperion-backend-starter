
import asyncio
import hashlib
import hmac
import json
import logging
import uuid

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import settings
from app.database import AsyncSessionLocal, engine, set_tenant_context
from app.models import Tenant, Lead, WebhookIdempotency
from app.schemas import LeadWebhook
from app.celery_app import celery_app
from app.tasks import qualify_lead


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Imperion Lead Ingestion & Qualification API",
    version="2.0.0",
)


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID", "")

    if not correlation_id or len(correlation_id) > 100:
        correlation_id = str(uuid.uuid4())

    request.state.correlation_id = correlation_id

    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/health/ready")
async def readiness():
    redis = None

    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

        redis = Redis.from_url(settings.REDIS_URL)
        await redis.ping()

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
        raise HTTPException(
            status_code=503,
            detail=f"Service not ready: {str(exc)}",
        ) from exc

    finally:
        if redis is not None:
            await redis.aclose()


@app.post("/v1/webhooks/{tenant_slug}/leads")
async def ingest_lead(
    tenant_slug: str,
    request: Request,
    x_webhook_signature: str = Header(default=""),
    x_idempotency_key: str = Header(default=""),
):
    if not x_idempotency_key.strip():
        raise HTTPException(
            status_code=400,
            detail="X-Idempotency-Key is required",
        )

    if len(x_idempotency_key) > 255:
        raise HTTPException(
            status_code=400,
            detail="X-Idempotency-Key must be at most 255 characters",
        )

    raw_body = await request.body()
    request_hash = hashlib.sha256(raw_body).hexdigest()

    # Resolve the active tenant before applying tenant-scoped RLS.
    async with AsyncSessionLocal() as session:
        tenant = await session.scalar(
            select(Tenant).where(
                Tenant.slug == tenant_slug,
                Tenant.is_active.is_(True),
            )
        )

        if not tenant:
            raise HTTPException(404, "Tenant not found")

        tenant_id = tenant.id
        secret = tenant.webhook_secret

    # Verify HMAC against the exact raw request body.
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
        raise HTTPException(401, "Invalid webhook signature")

    try:
        payload = LeadWebhook.model_validate_json(raw_body)
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail="Invalid lead payload",
        ) from exc

    correlation_id = request.state.correlation_id

    lead_id = None
    duplicate = False
    created_lead = False

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)

                # Serialize requests using the same tenant-scoped
                # idempotency key. The lock is released at transaction end.
                lock_key = (
                    f"{tenant_id}:{x_idempotency_key}"
                )

                await session.execute(
                    text(
                        """
                        SELECT pg_advisory_xact_lock(
                            hashtextextended(:lock_key, 0)
                        )
                        """
                    ),
                    {"lock_key": lock_key},
                )

                # First check whether this exact idempotency key
                # has already been processed.
                existing_idempotency = await session.scalar(
                    select(WebhookIdempotency).where(
                        WebhookIdempotency.tenant_id == tenant_id,
                        WebhookIdempotency.idempotency_key
                        == x_idempotency_key,
                    )
                )

                if existing_idempotency:
                    if existing_idempotency.request_hash != request_hash:
                        raise HTTPException(
                            status_code=409,
                            detail=(
                                "Idempotency key was already used "
                                "with a different request body"
                            ),
                        )

                    lead_id = existing_idempotency.lead_id
                    duplicate = True

                else:
                    # Insert the lead. If another request already
                    # inserted the same external ID, reuse that lead.
                    statement = (
                        pg_insert(Lead)
                        .values(
                            tenant_id=tenant_id,
                            external_lead_id=payload.external_lead_id,
                            name=payload.name,
                            email=str(payload.email),
                            company=payload.company,
                            message=payload.message,
                            raw_payload=json.loads(raw_body),
                            status="INGESTED",
                            qualification_status="PENDING",
                            qualification_attempts=0,
                            qualification_correlation_id=correlation_id,
                        )
                        .on_conflict_do_nothing(
                            constraint="uq_leads_tenant_external_id"
                        )
                        .returning(Lead.id)
                    )

                    inserted_lead_id = await session.scalar(statement)

                    if inserted_lead_id is not None:
                        lead_id = inserted_lead_id
                        created_lead = True
                    else:
                        lead = await session.scalar(
                            select(Lead).where(
                                Lead.tenant_id == tenant_id,
                                Lead.external_lead_id
                                == payload.external_lead_id,
                            )
                        )

                        if not lead:
                            raise HTTPException(
                                status_code=409,
                                detail="Concurrent ingestion conflict",
                            )

                        lead_id = lead.id
                        duplicate = True

                    # Persist the idempotency key and request hash
                    # in the same transaction as the lead.
                    session.add(
                        WebhookIdempotency(
                            tenant_id=tenant_id,
                            idempotency_key=x_idempotency_key,
                            request_hash=request_hash,
                            lead_id=lead_id,
                        )
                    )

    except HTTPException:
        raise

    # Attempt immediate scheduling only for a newly created lead.
    # The PENDING database state remains recoverable if this fails.
    qualification_enqueued = False

    if created_lead:
        try:
            qualify_lead.delay(
                str(tenant_id),
                str(lead_id),
                correlation_id,
            )
            qualification_enqueued = True

        except Exception:
            logger.exception(
                "Qualification enqueue failed; lead remains PENDING",
                extra={
                    "correlation_id": correlation_id,
                    "tenant_id": str(tenant_id),
                    "lead_id": str(lead_id),
                },
            )

    logger.info(
        "lead_ingested",
        extra={
            "correlation_id": correlation_id,
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "duplicate": duplicate,
        },
    )

    return JSONResponse(
        status_code=200 if duplicate else 202,
        content={
            "lead_id": str(lead_id),
            "status": "accepted",
            "duplicate": duplicate,
            "correlation_id": correlation_id,
            "qualification_enqueued": qualification_enqueued,
        },
    )
