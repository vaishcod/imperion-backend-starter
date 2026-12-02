
from celery import Celery

from app.config import settings


celery_app = Celery(
    "imperion",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=["app.tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",

    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_reject_on_worker_lost=True,
    broker_connection_retry_on_startup=True,

    timezone="UTC",
    enable_utc=True,

    beat_schedule={
        "reconcile-outbox-every-30-seconds": {
            "task": "app.tasks.reconcile_outbox",
            "schedule": 30.0,
        },
        "reconcile-qualification-every-30-seconds": {
            "task": "app.tasks.reconcile_qualifications",
            "schedule": 30.0,
        },
    },
)
