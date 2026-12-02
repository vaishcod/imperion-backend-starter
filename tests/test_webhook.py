
import hashlib
import hmac
import uuid

import pytest
from fastapi.testclient import TestClient

from app.main import app, qualify_lead


TENANT = "demo"
SECRET = "demo_webhook_secret_2026"


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client


def make_request(client, external_id, signature_override=None):
    payload = {
        "external_lead_id": external_id,
        "name": "Integration Test User",
        "email": "integration@example.com",
        "company": "Test Company",
        "message": "Interested in product pricing",
    }

    import json
    body = json.dumps(payload).encode()

    signature = hmac.new(
        SECRET.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()

    if signature_override is not None:
        signature = signature_override

    response = client.post(
        f"/v1/webhooks/{TENANT}/leads",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-Webhook-Signature": f"sha256={signature}",
            "X-Idempotency-Key": external_id,
        },
    )

    return response


def test_invalid_signature_returns_401(client):
    response = make_request(
        client,
        f"INVALID-{uuid.uuid4()}",
        signature_override="invalid-signature",
    )

    assert response.status_code == 401


def test_missing_idempotency_key_returns_400(client):
    response = client.post(
        f"/v1/webhooks/{TENANT}/leads",
        json={
            "external_lead_id": "MISSING-KEY",
            "name": "Test User",
            "email": "test@example.com",
        },
        headers={
            "X-Webhook-Signature": "sha256=invalid",
        },
    )

    assert response.status_code == 400


def test_unknown_tenant_returns_404(client):
    response = client.post(
        "/v1/webhooks/tenant-does-not-exist/leads",
        json={},
        headers={
            "X-Idempotency-Key": "UNKNOWN-001",
        },
    )

    assert response.status_code == 404


def test_valid_webhook_enqueues_qualification_once(
    client,
    monkeypatch,
):
    enqueue_mock = monkeypatch.patch if False else None

    calls = []

    def fake_delay(*args, **kwargs):
        calls.append(args)

    monkeypatch.setattr(qualify_lead, "delay", fake_delay)

    external_id = f"PYTEST-{uuid.uuid4()}"

    first = make_request(client, external_id)
    second = make_request(client, external_id)

    assert first.status_code == 202
    assert first.json()["duplicate"] is False
    assert first.json()["qualification_enqueued"] is True

    assert second.status_code == 200
    assert second.json()["duplicate"] is True
    assert second.json()["qualification_enqueued"] is False

    assert first.json()["lead_id"] == second.json()["lead_id"]
    assert len(calls) == 1
