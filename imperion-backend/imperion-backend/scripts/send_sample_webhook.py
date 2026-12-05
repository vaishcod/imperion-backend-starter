"""Send one HMAC-signed lead webhook to the demo tenant, then print the lead.

Usage: python scripts/send_sample_webhook.py   (reads API URL and demo tenant from env/.env)
"""
import hashlib
import hmac
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.config import settings  # noqa: E402

API = os.getenv("TEST_API_URL", "http://localhost:8000")
ref = f"demo-{int(time.time())}"
body = json.dumps({"external_lead_id": ref, "name": "Ada Example", "company": "Example Ltd",
                   "email": "ada@example.test", "message": "Need pricing and a demo"}).encode()
sig = "sha256=" + hmac.new(settings.DEMO_WEBHOOK_SECRET.encode(), body, hashlib.sha256).hexdigest()
req = urllib.request.Request(f"{API}/v1/webhooks/{settings.DEMO_TENANT_SLUG}/leads", data=body, method="POST",
                             headers={"Content-Type": "application/json", "X-Imperion-Signature": sig,
                                      "X-Idempotency-Key": ref, "X-Correlation-ID": f"corr-{ref}"})
with urllib.request.urlopen(req) as resp:
    accepted = json.loads(resp.read())
    print(resp.status, accepted)

for _ in range(30):  # mock CRM answers 503, 503, 200 per delivery id, so allow a few seconds
    time.sleep(1)
    req = urllib.request.Request(f"{API}/v1/leads/{accepted['lead_id']}",
                                 headers={"X-API-Key": settings.DEMO_API_KEY})
    lead = json.loads(urllib.request.urlopen(req).read())
    if lead["status"] in ("DISPATCHED", "DISPATCH_FAILED", "FAILED_PERMANENT"):
        break
print(json.dumps({k: lead[k] for k in ("status", "qualification", "delivery")}, indent=2))
