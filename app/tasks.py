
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


class TransientQualificationError(Exception):
    """An error that may succeed when retried."""


class PermanentQualificationError(Exception):
    """An error that should not be retried."""


async def mark_qualification_failed(tenant_id, lead_id, error):
    """Record a permanent qualification failure for the lead."""
    tenant_id = UUID(tenant_id)
    lead_id = UUID(lead_id)

    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            lead = await session.scalar(
                select(Lead).where(Lead.id == lead_id)
            )

            if lead:
                lead.status = "FAILED_PERMANENT"

    logger.error(
        "Lead qualification permanently failed",
        extra={
            "tenant_id": str(tenant_id),
            "lead_id": str(lead_id),
            "error": str(error)[:500],
        },
    )


async def qualify_async(tenant_id, lead_id, correlation_id):
    tenant_id = UUID(tenant_id)
    lead_id = UUID(lead_id)

    # Step 1: Load lead and check whether it is already qualified.
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            existing = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )

            if existing:
                logger.info(
                    "Lead already qualified; skipping duplicate task",
                    extra={
                        "tenant_id": str(tenant_id),
                        "lead_id": str(lead_id),
                        "correlation_id": correlation_id,
                    },
                )
                return

            lead = await session.scalar(
                select(Lead).where(Lead.id == lead_id)
            )

            if not lead:
                logger.warning("Lead not found")
                return

            # lead_id is required by the mock LLM request schema.
            lead_data = {
                "lead_id": str(lead_id),
                "name": lead.name,
                "email": lead.email,
                "company": lead.company,
                "message": lead.message,
            }

    # Step 2: Call LLM. Initial attempt + maximum 2 corrections.
    result = None
    raw = None

    async with httpx.AsyncClient(timeout=15) as client:
        for attempt in range(3):
            try:
                response = await client.post(
                    settings.MOCK_LLM_URL,
                    json={
                        **lead_data,
                        "correction_attempt": attempt,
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
                    "Invalid LLM response; correction attempt %s",
                    attempt + 1,
                )

                if attempt == 2:
                    raise PermanentQualificationError(
                        "LLM returned invalid data after 2 corrections"
                    ) from exc

    if result is None:
        raise PermanentQualificationError(
            "LLM did not return a valid qualification result"
        )

    # Step 3: Save qualification and create CRM outbox event.
    event_id = None

    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            existing = await session.scalar(
                select(QualificationResult).where(
                    QualificationResult.tenant_id == tenant_id,
                    QualificationResult.lead_id == lead_id,
                )
            )

            if existing:
                return

            lead = await session.scalar(
                select(Lead).where(Lead.id == lead_id)
            )

            if not lead:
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

            event = OutboxEvent(
                tenant_id=tenant_id,
                lead_id=lead_id,
                event_type="CRM_LEAD_SYNC",
                status="DISPATCH_PENDING",
                payload={
                    **lead_data,
                    "qualification": result.model_dump(),
                },
            )

            session.add(event)
            await session.flush()

            event_id = str(event.id)

    # Step 4: Queue CRM delivery after the database transaction commits.
    dispatch_crm.delay(
        str(tenant_id),
        event_id,
        correlation_id,
    )


@celery_app.task(
    bind=True,
    name="app.tasks.qualify_lead",
    acks_late=True,
    max_retries=5,
)
def qualify_lead(self, tenant_id, lead_id, correlation_id=""):
    try:
        asyncio.run(
            qualify_async(tenant_id, lead_id, correlation_id)
        )

    except TransientQualificationError as exc:
        logger.exception(
            "Temporary lead qualification failure",
            extra={
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "correlation_id": correlation_id,
            },
        )

        if self.request.retries >= self.max_retries:
            asyncio.run(
                mark_qualification_failed(tenant_id, lead_id, exc)
            )
            raise

        countdown = min(
            (2 ** self.request.retries) + random.uniform(0, 1),
            60,
        )

        raise self.retry(
            exc=exc,
            countdown=countdown,
        )

    except PermanentQualificationError as exc:
        asyncio.run(
            mark_qualification_failed(tenant_id, lead_id, exc)
        )
        logger.exception("Permanent qualification error")
        raise

    except Exception as exc:
        asyncio.run(
            mark_qualification_failed(tenant_id, lead_id, exc)
        )
        logger.exception(
            "Unexpected qualification failure",
            extra={
                "tenant_id": tenant_id,
                "lead_id": lead_id,
                "correlation_id": correlation_id,
            },
        )
        raise


async def deliver_async(tenant_id, event_id, correlation_id):
    tenant_id = UUID(tenant_id)
    event_uuid = UUID(event_id)

    # Get tenant-specific CRM URL.
    async with AsyncSessionLocal() as session:
        tenant = await session.scalar(
            select(Tenant).where(Tenant.id == tenant_id)
        )

        crm_url = (
            tenant.crm_webhook_url or settings.MOCK_CRM_URL
            if tenant else settings.MOCK_CRM_URL
        )

    # Claim event using a database lock.
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            event = await session.scalar(
                select(OutboxEvent)
                .where(OutboxEvent.id == event_uuid)
                .with_for_update()
            )

            if not event or event.status == "DELIVERED":
                return {"status": "DELIVERED"}

            if event.status == "SENDING":
                if (
                    event.locked_until
                    and event.locked_until > datetime.now(timezone.utc)
                ):
                    return {"status": "ALREADY_PROCESSING"}

            event.status = "SENDING"
            event.locked_until = (
                datetime.now(timezone.utc) + timedelta(minutes=2)
            )

            payload = event.payload
            delivery_id = event.delivery_id

    status_code = None
    response_body = None
    error_message = None

    # Send CRM request using a stable delivery ID.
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

    # Record attempt and update outbox state.
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await set_tenant_context(session, tenant_id)

            event = await session.scalar(
                select(OutboxEvent).where(
                    OutboxEvent.id == event_uuid
                )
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

            if status_code in (200, 201, 202, 409):
                event.status = "DELIVERED"
                event.last_error = None
                return {"status": "DELIVERED"}

            event.last_error = error_message or (
                f"CRM returned HTTP {status_code}"
            )

            if (
                status_code
                and 400 <= status_code < 500
                and status_code != 429
            ):
                event.status = "FAILED_PERMANENT"
                return {"status": "FAILED_PERMANENT"}

            if event.attempts >= 5:
                event.status = "FAILED_PERMANENT"
                return {"status": "FAILED_PERMANENT"}

            event.status = "RETRY"

    raise RuntimeError("CRM delivery needs retry")


@celery_app.task(
    bind=True,
    name="app.tasks.dispatch_crm",
    acks_late=True,
    max_retries=5,
)
def dispatch_crm(self, tenant_id, event_id, correlation_id=""):
    try:
        return asyncio.run(
            deliver_async(tenant_id, event_id, correlation_id)
        )

    except Exception as exc:
        logger.exception(
            "CRM delivery failed",
            extra={
                "tenant_id": tenant_id,
                "correlation_id": correlation_id,
            },
        )

        countdown = min(
            (2 ** self.request.retries) + random.uniform(0, 1),
            60,
        )

        raise self.retry(
            exc=exc,
            countdown=countdown,
        )


async def reconcile_async():
    async with AsyncSessionLocal() as session:
        tenants = (
            await session.scalars(select(Tenant.id))
        ).all()

    for tenant_id in tenants:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await set_tenant_context(session, tenant_id)

                events = (
                    await session.scalars(
                        select(OutboxEvent).where(
                            or_(
                                OutboxEvent.status.in_(
                                    ["DISPATCH_PENDING", "RETRY"]
                                ),
                                (
                                    (OutboxEvent.status == "SENDING")
                                    & (
                                        OutboxEvent.locked_until
                                        < datetime.now(timezone.utc)
                                    )
                                ),
                            )
                        )
                    )
                ).all()

                for event in events:
                    event.status = "DISPATCH_PENDING"
                    event.locked_until = None

                    dispatch_crm.delay(
                        str(tenant_id),
                        str(event.id),
                        "outbox-reconciliation",
                    )


@celery_app.task(name="app.tasks.reconcile_outbox")
def reconcile_outbox():
    asyncio.run(reconcile_async())
