"""Celery app, qualification pipeline, transactional-outbox dispatcher and reconciliation."""
import asyncio
import logging
import uuid
from datetime import timedelta
from typing import Any

from celery import Celery, Task
from sqlalchemy import func, or_, select, update

from app.config import settings
from app.db import all_tenant_ids, tenant_session
from app.models import Lead, LeadNote, OutboxEvent, QualificationResult, Tenant
from app.obs import bind, current, log, setup_logging
from app.services import llm
from app.services.legacy_processor import forward_to_crm

setup_logging()
celery = Celery("imperion", broker=settings.REDIS_URL)
celery.conf.update(
    task_serializer="json",
    accept_content=["json"],  # never pickle
    task_acks_late=True,
    task_reject_on_worker_lost=True,  # killed worker => message redelivered
    worker_prefetch_multiplier=1,
    task_soft_time_limit=60,  # > (1 + LLM_MAX_CORRECTIONS) * LLM_TIMEOUT_SECONDS
    task_time_limit=90,
    task_ignore_result=True,
    worker_hijack_root_logger=False,
    beat_schedule={"reconcile": {"task": "reconcile", "schedule": settings.RECONCILE_INTERVAL_SECONDS}},
)

DELIVERY_NAMESPACE = uuid.UUID("6f1c2d1e-3b7a-4c55-9a43-0c6f6c1d2e10")
CID_HEADER = "x_correlation_id"


def delivery_id_for(tenant_id: Any, lead_id: Any) -> uuid.UUID:
    """Deterministic: the same logical delivery always carries the same X-Delivery-ID."""
    return uuid.uuid5(DELIVERY_NAMESPACE, f"{tenant_id}:{lead_id}")


def enqueue(task: Task, tenant_id: Any, obj_id: Any, **options: Any) -> None:
    """Small JSON payload: stable ids + explicit tenant id; correlation id in task headers."""
    task.apply_async(args=[str(tenant_id), str(obj_id)],
                     headers={CID_HEADER: current("correlation_id")}, **options)


def _start(task: Task, tenant_id: str, lead_id: str | None = None) -> None:
    cid = getattr(task.request, CID_HEADER, None) or (task.request.headers or {}).get(CID_HEADER)
    bind(correlation_id=cid, tenant_id=tenant_id, lead_id=lead_id)


# ---------------------------------------------------------------- qualification
async def qualify(tenant_id: str, lead_id: str) -> tuple[str | None, uuid.UUID | None]:
    async with tenant_session(tenant_id) as s:
        # Row lock = only one worker scores a lead; duplicates skip instead of calling the LLM.
        lead = (await s.execute(
            select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id, Lead.status == "INGESTED")
            .with_for_update(skip_locked=True)
        )).scalar_one_or_none()
        if lead is None:
            log("qualification.skipped")
            return None, None
        bind(correlation_id=current("correlation_id") or lead.correlation_id)
        data = {"lead_id": str(lead.id), "name": lead.name, "company": lead.company,
                "email": lead.email, "message": lead.message, "source": lead.source}
        try:
            result, error, calls = await llm.qualify(data)
        except llm.PermanentLLMError as exc:
            result, error, calls = None, str(exc), 1
        if result is None:
            lead.status = "FAILED_PERMANENT"
            lead.last_error = f"qualification failed after {calls} LLM call(s): {error}"
            log("qualification.failed_permanent", logging.ERROR, llm_calls=calls, error=error)
            return "FAILED_PERMANENT", None

        notes = (await s.execute(select(LeadNote.content).where(LeadNote.lead_id == lead.id))).scalars().all()
        s.add(QualificationResult(tenant_id=lead.tenant_id, lead_id=lead.id, llm_attempts=calls,
                                  **result.model_dump()))
        delivery_id = delivery_id_for(lead.tenant_id, lead.id)
        outbox = OutboxEvent(
            id=uuid.uuid4(), tenant_id=lead.tenant_id, lead_id=lead.id, delivery_id=delivery_id,
            payload={"delivery_id": str(delivery_id), "lead_id": str(lead.id), "tenant_id": tenant_id,
                     "external_lead_id": lead.external_lead_id, **{k: data[k] for k in
                     ("name", "company", "email", "message", "source")},
                     "notes": list(notes), "qualification": result.model_dump()},
        )
        s.add(outbox)  # qualification + delivery intent commit atomically
        lead.status, lead.last_error = "SCORED", None
        log("qualification.scored", tier=result.tier, score=result.score, llm_calls=calls)
        return "SCORED", outbox.id


async def fail_permanent(tenant_id: str, lead_id: str, error: str) -> None:
    async with tenant_session(tenant_id) as s:
        await s.execute(update(Lead).where(Lead.id == lead_id, Lead.status == "INGESTED")
                        .values(status="FAILED_PERMANENT", last_error=error))
    log("qualification.failed_permanent", logging.ERROR, error=error)


@celery.task(bind=True, name="qualify_lead", max_retries=settings.LLM_MAX_RETRIES)
def qualify_lead(self: Task, tenant_id: str, lead_id: str) -> str | None:
    _start(self, tenant_id, lead_id)
    try:
        status, outbox_id = asyncio.run(qualify(tenant_id, lead_id))
    except llm.TransientLLMError as exc:
        if self.request.retries >= self.max_retries:
            asyncio.run(fail_permanent(tenant_id, lead_id, f"LLM transient retries exhausted: {exc}"))
            return "FAILED_PERMANENT"
        delay = llm.backoff(self.request.retries)
        log("qualification.transient_retry", logging.WARNING, error=str(exc),
            retry=self.request.retries + 1, countdown=round(delay, 2))
        raise self.retry(countdown=delay)
    if outbox_id:
        enqueue(dispatch_outbox, tenant_id, outbox_id)
    return status


# ---------------------------------------------------------------- outbox dispatch
async def claim(tenant_id: str, outbox_id: str) -> tuple[OutboxEvent, str | None, str | None] | None:
    """Atomically lease one PENDING delivery. Concurrent claimers get None."""
    now = func.now()
    async with tenant_session(tenant_id) as s:
        ev = (await s.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == outbox_id, OutboxEvent.status == "PENDING",
                   or_(OutboxEvent.locked_until.is_(None), OutboxEvent.locked_until < now))
            .values(locked_until=now + timedelta(seconds=settings.CRM_LEASE_SECONDS),
                    attempts=OutboxEvent.attempts + 1, last_attempt_at=now)
            .returning(OutboxEvent)
            .execution_options(synchronize_session=False)
        )).scalar_one_or_none()
        if ev is None:
            return None
        lead = await s.get(Lead, ev.lead_id)
        lead.status = "DISPATCH_PENDING"
        url = (await s.execute(select(Tenant.crm_webhook_url).where(Tenant.id == ev.tenant_id))).scalar()
        return ev, url, lead.correlation_id


async def dispatch(tenant_id: str, outbox_id: str) -> str:
    claimed = await claim(tenant_id, outbox_id)
    if claimed is None:
        log("dispatch.skipped", outbox_id=outbox_id)
        return "SKIPPED"
    ev, url, cid = claimed
    bind(lead_id=ev.lead_id, correlation_id=current("correlation_id") or cid)
    if url:
        delivered, retryable, error = await forward_to_crm(url, ev.payload, ev.delivery_id, current("correlation_id"))
    else:
        delivered, retryable, error = False, False, "tenant has no CRM URL configured"
    exhausted = not delivered and (not retryable or ev.attempts >= settings.CRM_MAX_ATTEMPTS)
    status, lead_status = (("DISPATCHED", "DISPATCHED") if delivered else
                           ("FAILED", "DISPATCH_FAILED") if exhausted else ("PENDING", "DISPATCH_PENDING"))
    async with tenant_session(tenant_id) as s:
        # attempts acts as a fencing token: a worker whose lease expired cannot overwrite a newer claim.
        res = await s.execute(
            update(OutboxEvent).where(OutboxEvent.id == ev.id, OutboxEvent.attempts == ev.attempts)
            .values(status=status, locked_until=None, last_error=error,
                    dispatched_at=func.now() if delivered else None)
        )
        if res.rowcount:
            await s.execute(update(Lead).where(Lead.id == ev.lead_id).values(status=lead_status, last_error=error))
    log(f"dispatch.{status.lower()}", logging.INFO if delivered else logging.WARNING,
        attempt=ev.attempts, delivery_id=str(ev.delivery_id), error=error)
    return "RETRY" if status == "PENDING" else status


@celery.task(bind=True, name="dispatch_outbox", max_retries=None)
def dispatch_outbox(self: Task, tenant_id: str, outbox_id: str) -> str:
    _start(self, tenant_id)
    outcome = asyncio.run(dispatch(tenant_id, outbox_id))
    if outcome == "RETRY":  # attempts are capped by CRM_MAX_ATTEMPTS in the database
        raise self.retry(countdown=llm.backoff(self.request.retries))
    return outcome


# ---------------------------------------------------------------- reconciliation
async def find_stale() -> list[tuple[str, uuid.UUID, uuid.UUID]]:
    """Stale INGESTED leads and unleased PENDING deliveries older than the SLA, per tenant."""
    cutoff = func.now() - timedelta(seconds=settings.DISPATCH_SLA_SECONDS)
    work: list[tuple[str, uuid.UUID, uuid.UUID]] = []
    for tid in await all_tenant_ids():
        async with tenant_session(tid) as s:
            leads = (await s.execute(select(Lead.id).where(
                Lead.status == "INGESTED", Lead.updated_at < cutoff))).scalars().all()
            events = (await s.execute(select(OutboxEvent.id).where(
                OutboxEvent.status == "PENDING",
                or_(OutboxEvent.locked_until.is_(None), OutboxEvent.locked_until < func.now()),
                func.coalesce(OutboxEvent.last_attempt_at, OutboxEvent.created_at) < cutoff,
            ))).scalars().all()
        work += [("qualify", tid, i) for i in leads] + [("dispatch", tid, i) for i in events]
    return work


@celery.task(name="reconcile")
def reconcile() -> dict[str, int]:
    bind(correlation_id=f"reconcile-{uuid.uuid4().hex[:12]}", tenant_id=None, lead_id=None)
    work = asyncio.run(find_stale())
    for kind, tid, obj_id in work:  # safe to repeat: tasks re-check state and claim atomically
        enqueue(qualify_lead if kind == "qualify" else dispatch_outbox, tid, obj_id)
    counts = {k: sum(1 for w in work if w[0] == k) for k in ("qualify", "dispatch")}
    log("reconcile.completed", **counts)
    return counts
