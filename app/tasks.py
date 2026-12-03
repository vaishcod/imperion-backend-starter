
import asyncio
import logging
import random

from datetime import datetime, timedelta, timezone
from uuid import UUID

import httpx

from sqlalchemy import select, or_

from app.celery_app import celery_app
from app.config import settings
from app.database import AsyncSessionLocal, set_tenant_context

from app.models import (
    Tenant,
    Lead,
    QualificationResult,
    OutboxEvent,
    DeliveryAttempt,
)

from app.schemas import QualificationOutput


logger = logging.getLogger(__name__)

MAX_QUALIFICATION_ATTEMPTS = 5
MAX_LLM_CORRECTIONS = 2
MAX_CRM_ATTEMPTS = 5
RECOVERY_BATCH_SIZE = 100


class TransientQualificationError(Exception):
    """An error that may succeed when retried."""


class PermanentQualificationError(Exception):
    """An error that should not be retried."""


def utcnow():
    return datetime.now(timezone.utc)


def retry_delay(attempt):
    return min(
        (2 ** attempt) + random.uniform(0, 1),
        60,
    )


# ---------------------------------------------------------
# QUALIFICATION STATE MANAGEMENT
# ---------------------------------------------------------

async def claim_qualification(tenant_id, lead_id):
    """
    Atomically claim a qualification job.

    Only one worker can claim a lead at a time.
    """

    tenant_id = UUID(str(tenant_id))
    lead_id = UUID(str(lead_id))

    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            lead = await session.scalar(
                select(Lead)
                .where(
                    Lead.id == lead_id,
                    Lead.tenant_id == tenant_id,
                )
                .with_for_update(skip_locked=True)
            )

            if not lead:
                return None

            existing = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )

            if existing:
                lead.qualification_status = "COMPLETED"
                lead.qualification_locked_until = None
                lead.status = "QUALIFIED"
                return None

            now = utcnow()

            if lead.qualification_status == "FAILED_PERMANENT":
                return None

            if lead.qualification_available_at > now:
                return None

            if lead.qualification_status == "PROCESSING":
                if (
                    lead.qualification_locked_until
                    and lead.qualification_locked_until > now
                ):
                    return None

            elif lead.qualification_status != "PENDING":
                return None

            if lead.qualification_attempts >= MAX_QUALIFICATION_ATTEMPTS:
                lead.qualification_status = "FAILED_PERMANENT"
                lead.qualification_locked_until = None
                lead.status = "FAILED_PERMANENT"
                return None

            lead.qualification_status = "PROCESSING"
            lead.qualification_attempts += 1
            lead.qualification_locked_until = (
                now + timedelta(minutes=3)
            )

            return {
                "lead_id": str(lead.id),
                "name": lead.name,
                "email": lead.email,
                "company": lead.company,
                "message": lead.message,
                "attempt": lead.qualification_attempts,
                "correlation_id": (
                    lead.qualification_correlation_id or ""
                ),
            }


async def update_qualification_retry(
    tenant_id,
    lead_id,
    error,
    delay,
    permanent=False,
):
    tenant_id = UUID(str(tenant_id))
    lead_id = UUID(str(lead_id))

    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            lead = await session.scalar(
                select(Lead)
                .where(
                    Lead.id == lead_id,
                    Lead.tenant_id == tenant_id,
                )
                .with_for_update()
            )

            if not lead:
                return

            lead.qualification_locked_until = None

            if permanent:
                lead.qualification_status = "FAILED_PERMANENT"
                lead.status = "FAILED_PERMANENT"
            else:
                lead.qualification_status = "PENDING"
                lead.qualification_available_at = (
                    utcnow() + timedelta(seconds=delay)
                )
                lead.status = "INGESTED"

            logger.warning(
                "qualification_state_updated",
                extra={
                    "tenant_id": str(tenant_id),
                    "lead_id": str(lead_id),
                    "attempt": lead.qualification_attempts,
                    "permanent": permanent,
                    "error": str(error)[:500],
                },
            )


# ---------------------------------------------------------
# AI QUALIFICATION
# ---------------------------------------------------------

async def qualify_async(tenant_id, lead_id, correlation_id):
    tenant_id = UUID(str(tenant_id))
    lead_id = UUID(str(lead_id))

    # Claim the job before making any external LLM call.
    lead_data = await claim_qualification(
        tenant_id,
        lead_id,
    )

    if not lead_data:
        logger.info(
            "qualification_skipped",
            extra={
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
                "correlation_id": correlation_id,
            },
        )
        return

    correlation_id = (
        lead_data["correlation_id"] or correlation_id
    )

    result = None
    raw = None

    # Initial LLM attempt + maximum two correction attempts.
    async with httpx.AsyncClient(timeout=15) as client:

        for correction_attempt in range(MAX_LLM_CORRECTIONS + 1):

            try:
                response = await client.post(
                    settings.MOCK_LLM_URL,
                    json={
                        "lead_id": str(lead_id),
                        "name": lead_data["name"],
                        "email": lead_data["email"],
                        "company": lead_data["company"],
                        "message": lead_data["message"],
                        "correction_attempt": correction_attempt,
                    },
                    headers={
                        "X-Correlation-ID": correlation_id,
                    },
                )

                response.raise_for_status()

                raw = response.json()

                result = QualificationOutput.model_validate(raw)

                break

            except httpx.HTTPStatusError as exc:

                status_code = exc.response.status_code

                if status_code in (429, 502, 503, 504):
                    raise TransientQualificationError(
                        f"Temporary LLM HTTP error: {status_code}"
                    ) from exc

                raise PermanentQualificationError(
                    f"LLM returned HTTP {status_code}"
                ) from exc

            except httpx.RequestError as exc:

                raise TransientQualificationError(
                    "LLM service unavailable"
                ) from exc

            except (ValueError, TypeError) as exc:

                logger.warning(
                    "llm_invalid_response",
                    extra={
                        "tenant_id": str(tenant_id),
                        "lead_id": str(lead_id),
                        "correction_attempt": correction_attempt,
                    },
                )

                if correction_attempt == MAX_LLM_CORRECTIONS:
                    raise PermanentQualificationError(
                        "LLM returned invalid data after two corrections"
                    ) from exc

    if result is None:
        raise PermanentQualificationError(
            "LLM did not return a valid qualification result"
        )

    # Save qualification and CRM outbox event atomically.
    async with AsyncSessionLocal() as session:
        async with session.begin():

            await set_tenant_context(session, tenant_id)

            lead = await session.scalar(
                select(Lead)
                .where(
                    Lead.id == lead_id,
                    Lead.tenant_id == tenant_id,
                )
                .with_for_update()
            )

            if not lead:
                return

            existing = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )

            if existing:
                lead.qualification_status = "COMPLETED"
                lead.qualification_locked_until = None
                lead.status = "QUALIFIED"
                return

            session.add(
                QualificationResult(
                    tenant_id=tenant_id,
                    lead_id=lead_id,
                    score=result.score,
                    tier=result.tier,
                    intent_category=result.intent_category,
                    reasoning=result.reasoning,
                    model_name="mock-llm",
                    raw_response=raw,
                )
            )

            lead.status = "QUALIFIED"
            lead.qualification_status = "COMPLETED"
            lead.qualification_locked_until = None

            event = OutboxEvent(
                tenant_id=tenant_id,
                lead_id=lead_id,
                event_type="CRM_LEAD_SYNC",
                status="DISPATCH_PENDING",
                payload={
                    **{
                        "lead_id": str(lead_id),
                        "name": lead.name,
                        "email": lead.email,
                        "company": lead.company,
                        "message": lead.message,
                    },
                    "qualification": result.model_dump(),
                },
            )

            session.add(event)
            await session.flush()

            event_id = str(event.id)

    # Queue CRM delivery only after transaction commit.
    try:
        dispatch_crm.delay(
            str(tenant_id),
            event_id,
            correlation_id,
        )
    except Exception:
        logger.exception(
            "crm_enqueue_failed_outbox_will_recover",
            extra={
                "tenant_id": str(tenant_id),
                "lead_id": str(lead_id),
                "correlation_id": correlation_id,
            },
        )


@celery_app.task(
    bind=True,
    name="app.tasks.qualify_lead",
    acks_late=True,
    max_retries=5,
    soft_time_limit=60,
    time_limit=90,
)
def qualify_lead(self, tenant_id, lead_id, correlation_id=""):

    try:
        asyncio.run(
            qualify_async(
                tenant_id,
                lead_id,
                correlation_id,
            )
        )

    except PermanentQualificationError as exc:

        asyncio.run(
            update_qualification_retry(
                tenant_id,
                lead_id,
                exc,
                delay=0,
                permanent=True,
            )
        )

        logger.exception("qualification_permanent_failure")

        raise

    except Exception as exc:

        attempt = self.request.retries

        permanent = attempt >= self.max_retries

        delay = retry_delay(attempt)

        asyncio.run(
            update_qualification_retry(
                tenant_id,
                lead_id,
                exc,
                delay=delay,
                permanent=permanent,
            )
        )

        logger.exception(
            "qualification_task_failure",
            extra={
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "correlation_id": correlation_id,
            },
        )

        if permanent:
            raise

        raise self.retry(
            exc=exc,
            countdown=delay,
        )


# ---------------------------------------------------------
# CRM OUTBOX DELIVERY
# ---------------------------------------------------------

async def deliver_async(tenant_id, event_id, correlation_id):

    tenant_id = UUID(str(tenant_id))
    event_uuid = UUID(str(event_id))

    # Resolve tenant-specific CRM URL.
    async with AsyncSessionLocal() as session:

        tenant = await session.scalar(
            select(Tenant).where(Tenant.id == tenant_id)
        )

        crm_url = (
            tenant.crm_webhook_url or settings.MOCK_CRM_URL
            if tenant
            else settings.MOCK_CRM_URL
        )

    # Claim the outbox event using a row lock.
    async with AsyncSessionLocal() as session:
        async with session.begin():

            await set_tenant_context(session, tenant_id)

            event = await session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.id == event_uuid,
                    OutboxEvent.tenant_id == tenant_id,
                )
                .with_for_update()
            )

            if not event:
                return {"status": "MISSING"}

            if event.status == "DELIVERED":
                return {"status": "DELIVERED"}

            now = utcnow()

            if event.available_at > now:
                return {"status": "NOT_READY"}

            if event.status == "SENDING":

                if event.locked_until and event.locked_until > now:
                    return {"status": "ALREADY_PROCESSING"}

            if event.status == "FAILED_PERMANENT":
                return {"status": "FAILED_PERMANENT"}

            event.status = "SENDING"
            event.locked_until = now + timedelta(minutes=2)

            payload = event.payload
            delivery_id = event.delivery_id

    status_code = None
    response_body = None
    error_message = None

    # External CRM call occurs outside the DB transaction.
    try:

        async with httpx.AsyncClient(timeout=10) as client:

            response = await client.post(
                crm_url,
                json=payload,
                headers={
                    "Content-Type": "application/json",
                    "X-Delivery-ID": delivery_id,
                    "X-Correlation-ID": correlation_id,
                },
            )

            status_code = response.status_code
            response_body = response.text[:4000]

    except httpx.RequestError as exc:

        error_message = str(exc)[:2000]

    # Record the attempt and update the outbox state.
    async with AsyncSessionLocal() as session:
        async with session.begin():

            await set_tenant_context(session, tenant_id)

            event = await session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.id == event_uuid,
                    OutboxEvent.tenant_id == tenant_id,
                )
                .with_for_update()
            )

            if not event:
                return {"status": "MISSING"}

            event.attempts += 1
            event.locked_until = None

            session.add(
                DeliveryAttempt(
                    tenant_id=tenant_id,
                    outbox_event_id=event_uuid,
                    attempt_number=event.attempts,
                    status_code=status_code,
                    response_body=response_body,
                    error_message=error_message,
                )
            )

            if (
                status_code is not None
                and (
                    200 <= status_code < 300
                    or status_code == 409
                )
            ):

                event.status = "DELIVERED"
                event.last_error = None

                return {"status": "DELIVERED"}

            event.last_error = error_message or (
                f"CRM returned HTTP {status_code}"
            )

            # Permanent client-side errors except rate limiting.
            if (
                status_code is not None
                and 400 <= status_code < 500
                and status_code != 429
            ):

                event.status = "FAILED_PERMANENT"

                return {"status": "FAILED_PERMANENT"}

            if event.attempts >= MAX_CRM_ATTEMPTS:

                event.status = "FAILED_PERMANENT"

                return {"status": "FAILED_PERMANENT"}

            event.status = "RETRY"
            event.available_at = (
                utcnow() + timedelta(seconds=retry_delay(event.attempts))
            )

            return {"status": "RETRY"}


@celery_app.task(
    bind=True,
    name="app.tasks.dispatch_crm",
    acks_late=True,
    max_retries=5,
    soft_time_limit=60,
    time_limit=90,
)
def dispatch_crm(self, tenant_id, event_id, correlation_id=""):

    try:

        return asyncio.run(
            deliver_async(
                tenant_id,
                event_id,
                correlation_id,
            )
        )

    except Exception as exc:

        logger.exception(
            "crm_dispatch_unexpected_failure",
            extra={
                "tenant_id": tenant_id,
                "event_id": event_id,
                "correlation_id": correlation_id,
            },
        )

        raise self.retry(
            exc=exc,
            countdown=retry_delay(self.request.retries),
        )


# ---------------------------------------------------------
# BEAT: QUALIFICATION RECOVERY
# ---------------------------------------------------------

async def reconcile_qualifications_async():

    async with AsyncSessionLocal() as session:

        tenant_ids = (
            await session.scalars(
                select(Tenant.id).where(Tenant.is_active.is_(True))
            )
        ).all()

    scheduled = 0

    for tenant_id in tenant_ids:

        lead_ids = []

        async with AsyncSessionLocal() as session:
            async with session.begin():

                await set_tenant_context(session, tenant_id)

                now = utcnow()

                leads = (
                    await session.scalars(
                        select(Lead)
                        .where(
                            or_(
                                Lead.qualification_status == "PENDING",
                                (
                                    (Lead.qualification_status == "PROCESSING")
                                    & (
                                        Lead.qualification_locked_until.is_(None)
                                        | (
                                            Lead.qualification_locked_until < now
                                        )
                                    )
                                ),
                            ),
                            Lead.qualification_available_at <= now,
                            Lead.qualification_attempts
                            < MAX_QUALIFICATION_ATTEMPTS,
                        )
                        .order_by(Lead.created_at)
                        .limit(RECOVERY_BATCH_SIZE)
                    )
                ).all()

                for lead in leads:
                    lead_ids.append(
                        (
                            str(lead.id),
                            lead.qualification_correlation_id or "",
                        )
                    )

        # Enqueue after the database transaction commits.
        for lead_id, correlation_id in lead_ids:

            try:
                qualify_lead.delay(
                    str(tenant_id),
                    lead_id,
                    correlation_id or "qualification-reconciliation",
                )

                scheduled += 1

            except Exception:

                logger.exception(
                    "qualification_recovery_enqueue_failed",
                    extra={
                        "tenant_id": str(tenant_id),
                        "lead_id": lead_id,
                    },
                )

    logger.info(
        "qualification_reconciliation_completed",
        extra={"scheduled": scheduled},
    )

    return scheduled


@celery_app.task(
    name="app.tasks.reconcile_qualifications"
)
def reconcile_qualifications():

    return asyncio.run(
        reconcile_qualifications_async()
    )


# ---------------------------------------------------------
# BEAT: CRM OUTBOX RECOVERY
# ---------------------------------------------------------

async def reconcile_outbox_async():

    async with AsyncSessionLocal() as session:

        tenant_ids = (
            await session.scalars(
                select(Tenant.id).where(Tenant.is_active.is_(True))
            )
        ).all()

    scheduled = 0

    for tenant_id in tenant_ids:

        event_ids = []

        async with AsyncSessionLocal() as session:
            async with session.begin():

                await set_tenant_context(session, tenant_id)

                now = utcnow()

                events = (
                    await session.scalars(
                        select(OutboxEvent)
                        .where(
                            or_(
                                OutboxEvent.status.in_(
                                    ["DISPATCH_PENDING", "RETRY"]
                                ),
                                (
                                    (OutboxEvent.status == "SENDING")
                                    & (
                                        OutboxEvent.locked_until.is_(None)
                                        | (OutboxEvent.locked_until < now)
                                    )
                                ),
                            ),
                            OutboxEvent.available_at <= now,
                        )
                        .order_by(OutboxEvent.created_at)
                        .limit(RECOVERY_BATCH_SIZE)
                    )
                ).all()

                for event in events:

                    event_ids.append(
                        str(event.id)
                    )

        # Enqueue after transaction commit.
        for event_id in event_ids:

            try:

                dispatch_crm.delay(
                    str(tenant_id),
                    event_id,
                    "outbox-reconciliation",
                )

                scheduled += 1

            except Exception:

                logger.exception(
                    "outbox_recovery_enqueue_failed",
                    extra={
                        "tenant_id": str(tenant_id),
                        "event_id": event_id,
                    },
                )

    logger.info(
        "outbox_reconciliation_completed",
        extra={"scheduled": scheduled},
    )

    return scheduled


@celery_app.task(
    name="app.tasks.reconcile_outbox"
)
def reconcile_outbox():

    return asyncio.run(
        reconcile_outbox_async()
    )
