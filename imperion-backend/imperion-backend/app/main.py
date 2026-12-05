import asyncio
import hashlib
import hmac
import json
import logging
import re
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import select, text

from app.config import settings
from app.db import engine, tenant_by_api_key_hash, tenant_by_slug, tenant_session
from app.models import LEAD_STATUSES, Lead, OutboxEvent, QualificationResult
from app.obs import bind, current, log, setup_logging
from app.services.legacy_processor import process_legacy_lead_forward
from app.tasks import celery, dispatch_outbox, enqueue, qualify_lead

setup_logging()
app = FastAPI(title="Imperion Lead Ingestion & Qualification API", version="1.0.0")
CID_RE = re.compile(r"[A-Za-z0-9._:-]{1,128}")


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    cid = request.headers.get("X-Correlation-ID", "")
    cid = cid if CID_RE.fullmatch(cid) else uuid4().hex
    bind(correlation_id=cid, tenant_id=None, lead_id=None)
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = cid
    return response


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def valid_signature(secret: str, body: bytes, header: str | None) -> bool:
    """HMAC-SHA256 over the raw body bytes; accepts `<hex>` or `sha256=<hex>`."""
    if not header:
        return False
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    provided = header.strip().removeprefix("sha256=").lower()
    return hmac.compare_digest(expected.encode(), provided.encode("utf-8", "replace"))


async def current_tenant(x_api_key: Annotated[str | None, Header()] = None) -> UUID:
    """Mandatory tenant-scoped dependency for every /v1/leads route."""
    tenant_id = x_api_key and await tenant_by_api_key_hash(hash_api_key(x_api_key))
    if not tenant_id:
        raise HTTPException(401, "Invalid API key")
    bind(tenant_id=tenant_id)
    return tenant_id


TenantId = Annotated[UUID, Depends(current_tenant)]


# ---------------------------------------------------------------- webhook edge
@app.post("/v1/webhooks/{tenant_slug}/leads")
async def ingest_lead(
    tenant_slug: str,
    request: Request,
    x_imperion_signature: Annotated[str | None, Header()] = None,
    x_idempotency_key: Annotated[str | None, Header(max_length=255)] = None,
) -> JSONResponse:
    body = await request.body()  # raw bytes, before any JSON parsing
    tenant = await tenant_by_slug(tenant_slug)
    if tenant is None or not valid_signature(tenant[1], body, x_imperion_signature):
        log("webhook.rejected", logging.WARNING, reason="invalid_signature")
        raise HTTPException(401, "Invalid signature")
    tenant_id = tenant[0]
    bind(tenant_id=tenant_id)
    try:
        payload = json.loads(body)
        async with tenant_session(tenant_id) as session:
            result = await process_legacy_lead_forward(
                session, tenant_id, payload, current("correlation_id"), x_idempotency_key)
    except ValueError as exc:  # bad JSON / missing fields
        raise HTTPException(422, str(exc)) from exc
    bind(lead_id=result["lead_id"])
    if result["created"]:
        try:  # kombu publish is blocking I/O: keep it off the event loop
            await run_in_threadpool(enqueue, qualify_lead, tenant_id, result["lead_id"])
        except Exception as exc:  # lead is durable; reconciliation re-enqueues stale INGESTED leads
            log("webhook.enqueue_failed", logging.ERROR, error=type(exc).__name__)
    log("webhook.accepted" if result["created"] else "webhook.duplicate")
    return JSONResponse(
        status_code=202 if result["created"] else 200,
        content={"lead_id": result["lead_id"], "status": "accepted" if result["created"] else "duplicate"},
    )


# ---------------------------------------------------------------- tenant-scoped API
def lead_out(lead: Lead, q: QualificationResult | None, ev: OutboxEvent | None) -> dict[str, Any]:
    return {
        "id": str(lead.id), "external_lead_id": lead.external_lead_id, "status": lead.status,
        "name": lead.name, "company": lead.company, "email": lead.email, "message": lead.message,
        "source": lead.source, "last_error": lead.last_error,
        "created_at": lead.created_at.isoformat(), "updated_at": lead.updated_at.isoformat(),
        "qualification": q and {"score": q.score, "tier": q.tier, "intent_category": q.intent_category,
                                "reasoning": q.reasoning, "llm_attempts": q.llm_attempts},
        "delivery": ev and {"delivery_id": str(ev.delivery_id), "status": ev.status, "attempts": ev.attempts,
                            "last_error": ev.last_error, "dispatched_at": ev.dispatched_at and ev.dispatched_at.isoformat()},
    }


def lead_query(tenant_id: UUID):
    return (select(Lead, QualificationResult, OutboxEvent)
            .outerjoin(QualificationResult, QualificationResult.lead_id == Lead.id)
            .outerjoin(OutboxEvent, OutboxEvent.lead_id == Lead.id)
            .where(Lead.tenant_id == tenant_id))  # defence in depth; RLS enforces it anyway


@app.get("/v1/leads")
async def list_leads(
    tenant_id: TenantId,
    status: Annotated[str | None, Query(pattern=f"^({'|'.join(LEAD_STATUSES)})$")] = None,
    tier: Annotated[str | None, Query(pattern="^(HOT|WARM|COLD)$")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    query = lead_query(tenant_id).order_by(Lead.created_at.desc(), Lead.id).limit(limit).offset(offset)
    if status:
        query = query.where(Lead.status == status)
    if tier:
        query = query.where(QualificationResult.tier == tier)
    async with tenant_session(tenant_id) as s:
        rows = (await s.execute(query)).all()
    return {"items": [lead_out(*r) for r in rows], "limit": limit, "offset": offset}


@app.get("/v1/leads/{lead_id}")
async def get_lead(lead_id: UUID, tenant_id: TenantId) -> dict[str, Any]:
    async with tenant_session(tenant_id) as s:
        row = (await s.execute(lead_query(tenant_id).where(Lead.id == lead_id))).first()
    if row is None:  # same answer whether the id is unknown or owned by another tenant
        raise HTTPException(404, "Lead not found")
    return lead_out(*row)


@app.post("/v1/leads/{lead_id}/replay", status_code=202)
async def replay_lead(lead_id: UUID, tenant_id: TenantId) -> dict[str, Any]:
    async with tenant_session(tenant_id) as s:
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
                                .with_for_update())).scalar_one_or_none()
        if lead is None:
            raise HTTPException(404, "Lead not found")
        ev = (await s.execute(select(OutboxEvent).where(OutboxEvent.lead_id == lead_id))).scalar_one_or_none()
        if ev is None:
            raise HTTPException(409, "Lead has no CRM delivery to replay")
        if ev.status == "DISPATCHED":
            raise HTTPException(409, "Delivery already acknowledged by the CRM")
        if ev.status == "FAILED":  # fresh attempt budget; same delivery_id is reused
            ev.status, ev.attempts = "PENDING", 0
            lead.status = "DISPATCH_PENDING"
    bind(lead_id=lead_id)
    await run_in_threadpool(enqueue, dispatch_outbox, tenant_id, ev.id)
    log("delivery.replay_requested", delivery_id=str(ev.delivery_id))
    return {"lead_id": str(lead_id), "delivery_id": str(ev.delivery_id), "status": "replay_queued"}


# ---------------------------------------------------------------- health
@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "booted"}


async def check_postgres() -> bool:
    async with engine.connect() as conn:
        return (await conn.execute(text("SELECT 1"))).scalar() == 1


async def check_redis(url: str = settings.REDIS_URL) -> bool:
    redis = Redis.from_url(url, socket_connect_timeout=2)
    try:
        return bool(await redis.ping())
    finally:
        await redis.aclose()


async def check_celery() -> bool:
    return bool(await run_in_threadpool(celery.control.ping, timeout=1.0))


async def _ok(check) -> bool:
    try:
        return await asyncio.wait_for(check, timeout=3)
    except Exception:
        return False


@app.get("/health/ready")
async def ready() -> JSONResponse:
    checks = dict(zip(("postgres", "redis", "celery_worker"),
                      await asyncio.gather(_ok(check_postgres()), _ok(check_redis()), _ok(check_celery()))))
    ok = all(checks.values())
    if not ok:
        log("health.not_ready", logging.WARNING, **checks)
    return JSONResponse(status_code=200 if ok else 503, content={"status": "ready" if ok else "not_ready", "checks": checks})
