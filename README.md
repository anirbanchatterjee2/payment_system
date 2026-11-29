# Payment Orchestration Platform

A production-shaped payment service built with Python and FastAPI. It handles payment intents, authorization and capture, refunds, settlements, reconciliation, merchant webhooks, and a double-entry ledger.

The project includes an in-process mock payment service provider (PSP), so the entire asynchronous pipeline can be exercised locally without third-party credentials.

## Features

- Idempotent create, capture, cancel, refund, and settlement operations
- Pessimistic database locking and state-machine-controlled payment transitions
- Transactional outbox for provider work and merchant events
- Automatic worker retries, bounded backoff, dead-letter handling, and stale-work recovery
- Signed inbound PSP webhooks and signed outbound merchant webhooks
- Integer minor-unit money handling with ISO 4217 currency precision
- Double-entry capture, refund, fee, and settlement accounting
- API-key authentication and scoped authorization
- Deterministic risk checks and configurable rate limiting
- Prometheus metrics, structured logs, request correlation IDs, health, readiness, and OpenAPI UI
- SQLite for local development and PostgreSQL/Redis-ready production settings

## Project Layout

```text
payments/
  api/                  FastAPI routes, middleware, schemas, and auth
  application/          Use cases, worker handlers, risk, ledger, and reconciliation
  domain/               Money, state machine, events, enums, and domain errors
  infrastructure/       SQLAlchemy, cache, PSP client, security, and metrics
  main.py               ASGI application
  worker.py             Outbox and webhook background worker
mock_psp/               Local deterministic payment processor
scripts/smoke_test.py    End-to-end verification script
docs/DESIGN_PRINCIPLES.md
  Engineering decisions and failure-mode design
```

## Requirements

- Python 3.11 or newer
- SQLite is sufficient for local development
- PostgreSQL and Redis are optional for production-style deployments

## Quick Start

Create and activate a virtual environment:

```powershell
python -m venv .venv
. .\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

Create a local environment file:

```powershell
Copy-Item .env.example .env
```

The defaults use SQLite and start with a development API key that is printed in the application log when the database is empty.

Run the API:

```powershell
python -m payments.main
```

Run the background worker in a second terminal:

```powershell
python -m payments.worker
```

The mock PSP can run in a third terminal:

```powershell
python -m mock_psp.app
```

Default local endpoints:

| Endpoint | Purpose |
|---|---|
| `http://localhost:8000/docs` | Swagger UI |
| `http://localhost:8000/redoc` | ReDoc |
| `http://localhost:8000/healthz` | Liveness |
| `http://localhost:8000/readyz` | Readiness |
| `http://localhost:8000/metrics` | Prometheus metrics |
| `http://localhost:8090/docs` | Mock PSP API |

All v1 application routes are served below `/v1`.

## Demo the API in Swagger

1. Start the mock PSP, API, and worker using the commands above.
2. Open [`http://localhost:8000/docs`](http://localhost:8000/docs).
3. In the API terminal logs, copy the one-time development API key printed when a fresh database is initialized.
4. Select **Authorize**, paste the key into the HTTP Bearer field, and authorize. Swagger adds the authorization scheme for you.
5. Expand **Payments → POST /v1/payments**, select **Try it out**, and use the prefilled `tok_visa` example. Enter a unique `Idempotency-Key` value when prompted.
6. Execute the request. The worker sends it to the mock PSP; use `GET /v1/payments/{payment_id}` to inspect the result, or add `?wait=true` to the create request to wait briefly for processing.
7. Try `tok_decline`, `tok_threeds`, or `tok_flaky` to demonstrate other provider outcomes. Check **Ledger → GET /v1/ledger/verify** to verify accounting invariants.

The development API key is a local demo credential. Do not use it outside development.

## Development API Key

For a fresh SQLite database, the API boot logs a development API key in the format:

```text
Authorization: Bearer <api-key>
```

Use the key when calling protected endpoints:

```powershell
$headers = @{
    "Authorization" = "Bearer <api-key>"
    "Content-Type" = "application/json"
}
```

Development seeding can be disabled with:

```text
PAY_SEED_DEVELOPMENT_API_KEY=false
```

For non-development environments, API keys should be created through the admin API or another controlled provisioning process.

## Create a Payment

```powershell
$headers = @{
    "Authorization" = "Bearer <api-key>"
    "Content-Type" = "application/json"
    "Idempotency-Key" = "order-123-payment-1"
}

$body = @{
    amount = "10.50"
    currency = "USD"
    customer_id = "cus_123"
    payment_method = @{
        type = "card"
        token = "tok_visa"
        brand = "visa"
        last4 = "4242"
    }
    description = "Order 123"
    metadata = @{ order_id = "123" }
} | ConvertTo-Json -Depth 5

$response = Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:8000/v1/payments?wait=true" `
    -Headers $headers `
    -Body $body

$response | ConvertTo-Json -Depth 8
```

`amount` is a decimal string such as `"10.50"`. The platform converts it once into integer minor units and stores it as `amount_minor`.

## Important Operations

Capture an authorization:

```http
POST /v1/payments/{payment_id}/capture
Idempotency-Key: <unique-key>
Authorization: Bearer <api-key>
```

Cancel a payment:

```http
POST /v1/payments/{payment_id}/cancel
Idempotency-Key: <unique-key>
Authorization: Bearer <api-key>
```

Create a refund:

```http
POST /v1/payments/{payment_id}/refunds
Idempotency-Key: <unique-key>
Authorization: Bearer <api-key>
Content-Type: application/json

{"amount":"2.50","reason":"customer_request"}
```

Verify ledger invariants:

```http
GET /v1/ledger/verify
Authorization: Bearer <api-key>
```

The full route list is available in Swagger UI or through `GET /openapi.json`.

## Mock PSP Tokens

| Token | Result |
|---|---|
| `tok_visa` | Successful capture |
| `tok_mastercard` | Successful capture |
| `tok_decline` | Card declined |
| `tok_insufficient` | Insufficient funds |
| `tok_threeds` | Requires 3-D Secure |
| `tok_slow` | Timeouts and retry behavior |
| `tok_flaky` | Fails twice, then succeeds |
| `tok_delayed` | Processing result returned through a webhook |

## Configuration

Copy `.env.example` to `.env` and prefix application environment variables with `PAY_`.

Key settings:

- `PAY_DATABASE_URL`
- `PAY_REDIS_URL`
- `PAY_API_KEY_PEPPER`
- `PAY_WEBHOOK_SIGNING_SECRET`
- `PAY_PSP_WEBHOOK_SECRET`
- `PAY_PSP_BASE_URL`
- `PAY_OUTBOX_POLL_INTERVAL_SECONDS`
- `PAY_RISK_ENABLED`
- `PAY_ENVIRONMENT`
- `PAY_AUTO_CREATE_SCHEMA`

Production requires explicit values for the API-key pepper and both webhook secrets. The application refuses to boot if development secrets are used with `PAY_ENVIRONMENT=production`.

For PostgreSQL:

```text
PAY_DATABASE_URL=postgresql+asyncpg://payments:password@localhost:5432/payments
PAY_AUTO_CREATE_SCHEMA=false
PAY_REDIS_URL=redis://localhost:6379/0
```

Run database migrations before starting the application when automatic schema creation is disabled:

```powershell
alembic upgrade head
```

## Testing

Run the end-to-end smoke test:

```powershell
python scripts/smoke_test.py
```

The smoke test uses a temporary SQLite database and a real worker/HTTP pipeline with an in-process mock PSP.

Run lint and tests if test files are present:

```powershell
ruff check .
pytest
```

## Production Notes

- Use PostgreSQL for durable application state and Redis for distributed locking/rate limiting.
- Run the API and worker as separate processes or containers.
- Set `PAY_AUTO_CREATE_SCHEMA=false` and manage schema changes with migrations.
- Replace development secrets and protect all webhook endpoints with the appropriate signing secrets.
- Monitor outbox lag, stale payments, webhook dead letters, provider call latency, and ledger verification.
- Keep a real processor behind the `PaymentProvider` interface.

## Further Reading

- [`docs/DESIGN_PRINCIPLES.md`](docs/DESIGN_PRINCIPLES.md) - detailed engineering decisions and failure handling
- [`docs/PROJECT_OVERVIEW.md`](docs/PROJECT_OVERVIEW.md) - why the project was built and what it demonstrates
- [`docs/INTERVIEW_FAQ.md`](docs/INTERVIEW_FAQ.md) - interview-oriented architecture and trade-off questions
