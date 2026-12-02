\# Architecture – Imperion Lead Ingestion \& Qualification



\## 1. Overview



This project implements a multi-tenant lead ingestion and qualification backend using FastAPI, PostgreSQL, Redis, Celery and Docker Compose.



\## 2. System Components



\- \*\*FastAPI:\*\* Receives authenticated webhook requests and exposes health endpoints.

\- \*\*PostgreSQL:\*\* Stores tenants, leads, qualification results, outbox events and delivery attempts.

\- \*\*Row-Level Security (RLS):\*\* Restricts tenant data using transaction-scoped `app.current\_tenant\_id`.

\- \*\*Redis:\*\* Acts as the Celery broker.

\- \*\*Celery Worker:\*\* Performs asynchronous lead qualification and CRM delivery.

\- \*\*Celery Beat:\*\* Schedules outbox reconciliation.

\- \*\*Mock Services:\*\* Simulate external LLM qualification and CRM APIs.



\## 3. Lead Ingestion Flow



1\. A tenant sends a lead webhook.

2\. The API resolves the active tenant.

3\. The API verifies the raw request body using HMAC-SHA256 and constant-time signature comparison.

4\. The payload is validated using Pydantic.

5\. A transaction establishes the tenant RLS context.

6\. The lead is inserted using tenant-scoped external lead identification.

7\. Duplicate requests reuse the existing lead and do not enqueue qualification again.

8\. New leads are submitted to Celery.



\## 4. Qualification Flow



1\. Celery loads the lead under its tenant context.

2\. The worker calls the configured mock LLM service.

3\. The response is validated against the qualification schema.

4\. The result contains a score, tier, intent category and reasoning.

5\. Transient errors are retried with exponential backoff and jitter.

6\. Permanently invalid responses are marked as failed.



\## 5. CRM Delivery and Outbox



Qualification creates an outbox event for CRM delivery.



The dispatcher:

\- Uses a stable delivery identifier.

\- Records each delivery attempt.

\- Retries transient failures.

\- Marks successful deliveries as DELIVERED.

\- Marks exhausted or permanent failures as FAILED\_PERMANENT.



Celery Beat periodically reconciles pending and expired events.



\## 6. Tenant Isolation



RLS is enabled and forced on tenant-owned tables. The application database role does not have BYPASSRLS privileges.



The API and background tasks establish transaction-scoped tenant context before accessing tenant-owned records.



\## 7. Reliability and Observability



\- Correlation IDs are propagated through webhook processing.

\- Database transactions protect lead and outbox writes.

\- Celery handles asynchronous processing.

\- Delivery attempts retain response and error details.

\- Readiness checks verify PostgreSQL, Redis and Celery availability.



\## 8. Testing



The current pytest suite includes schema validation and webhook tests. Database-backed webhook tests use the configured PostgreSQL database and mock the Celery enqueue operation.



\## 9. Known Implementation Considerations



\- The current webhook requires `X-Idempotency-Key`, but duplicate detection is based on `(tenant\_id, external\_lead\_id)`. The header is not independently persisted as an idempotency record.

\- The current webhook integration tests use the existing demo tenant.

\- The mock external services are intended for local assessment and testing, not production deployment.
