
from fastapi.testclient import TestClient

from app.main import app


DEMO_KEY = "demo_read_api_key_2026"
RLS_KEY = "rls_test_api_key_2026"

# Existing lead belonging to the demo tenant
DEMO_LEAD_ID = "c7219a0c-8d90-416a-8d04-87d525fa8242"


def test_missing_api_key_returns_401():
    with TestClient(app) as client:
        response = client.get("/v1/leads")

    assert response.status_code == 401


def test_invalid_api_key_returns_401():
    with TestClient(app) as client:
        response = client.get(
            "/v1/leads",
            headers={"X-Tenant-API-Key": "wrong-key"},
        )

    assert response.status_code == 401


def test_demo_tenant_can_list_its_leads():
    with TestClient(app) as client:
        response = client.get(
            "/v1/leads",
            headers={"X-Tenant-API-Key": DEMO_KEY},
        )

    assert response.status_code == 200
    assert "items" in response.json()


def test_rls_tenant_cannot_list_demo_leads():
    with TestClient(app) as client:
        response = client.get(
            "/v1/leads",
            headers={"X-Tenant-API-Key": RLS_KEY},
        )

    assert response.status_code == 200
    assert response.json()["items"] == []


def test_rls_tenant_cannot_access_demo_lead():
    with TestClient(app) as client:
        response = client.get(
            f"/v1/leads/{DEMO_LEAD_ID}",
            headers={"X-Tenant-API-Key": RLS_KEY},
        )

    assert response.status_code == 404
    assert response.json()["detail"] == "Lead not found"


def test_rls_tenant_cannot_replay_demo_lead():
    with TestClient(app) as client:
        response = client.post(
            f"/v1/leads/{DEMO_LEAD_ID}/replay",
            headers={"X-Tenant-API-Key": RLS_KEY},
        )

    assert response.status_code == 404


def test_invalid_pagination_returns_400():
    with TestClient(app) as client:
        response = client.get(
            "/v1/leads?limit=101",
            headers={"X-Tenant-API-Key": DEMO_KEY},
        )

    assert response.status_code == 400
