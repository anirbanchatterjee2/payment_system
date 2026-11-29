# Project Overview

## Why This Project Was Built

This project was built to demonstrate how a real payment orchestration service should behave under concurrency, retries, process crashes, webhook duplication, provider outages, and accounting failures.

A basic payment API can be implemented by calling a provider and updating a database row. That approach is insufficient for money movement because the provider, HTTP client, database, worker process, and merchant delivery system can all fail independently.

The project turns those failure modes into explicit designs:

- a payment request is not lost if the worker crashes;
- one logical retry does not create two charges;
- provider outcomes can arrive asynchronously;
- duplicate webhooks cannot change money twice;
- a successful capture always has corresponding ledger entries;
- stale or interrupted work can be recovered;
- the system exposes operational evidence instead of hiding failures.

## What It Is

The repository is a portfolio-grade backend reference implementation for a payment platform. Its main components are:

1. **FastAPI HTTP API**
   - Authenticates API keys
   - Checks scopes and rate limits
   - Validates decimal money and request payloads
   - Exposes payments, refunds, ledger, reconciliation, settlement, webhook, and admin operations

2. **Application services**
   - Implements payment, refund, ledger, settlement, reconciliation, risk, and idempotency use cases
   - Coordinates database units of work
   - Keeps network calls outside the main database transaction

3. **Domain model**
   - Represents money in integer minor units
   - Centralizes allowed status transitions
   - Defines typed events and domain exceptions
   - Keeps core rules independent of FastAPI and SQLAlchemy

4. **Transactional persistence**
   - Uses SQLAlchemy 2.0 with SQLite for local development and PostgreSQL compatibility
   - Stores payments, refunds, API keys, idempotency records, ledger entries, outbox events, webhook deliveries, and reconciliation data
   - Uses row locks, unique constraints, and optimistic versions

5. **Asynchronous worker**
   - Claims outbox work
   - Calls the PSP
   - Applies provider outcomes
   - Delivers signed merchant webhooks
   - Reaps stale work and updates operational gauges

6. **Mock PSP**
   - Provides deterministic local outcomes
   - Honors provider idempotency
   - Sends signed webhook events
   - Exercises timeout, retry, decline, 3-D Secure, delayed, and flaky responses

## Problems It Solves

### Duplicate payments

Every mutating API operation requires an idempotency key. The key, response, and business write are committed under one transaction. Duplicate requests replay the original response, while the same key with a different body is rejected.

The provider also receives payment-derived idempotency keys, preventing retries from creating duplicate processor charges.

### Lost asynchronous work

Business events and payment operations are written into a transactional outbox alongside the database state change. A worker claims and processes those events with database-safe locking. Process crashes leave claim records recoverable by the sweeper.

### Network calls and database locks

The worker does not hold a payment row lock while calling the PSP. It claims work, releases the transaction, performs the HTTP call, and locks the row again before applying the result.

### Concurrent capture and cancellation

Mutating operations lock the payment row before checking status and performing a transition. The state machine prevents invalid transitions such as capturing a payment twice or refunding a failed payment.

### Money drift

Money is stored in integer minor units rather than floating-point values. Decimal strings are converted at the API boundary. Ledger entries use debit/credit conventions and sorted account locking to prevent deadlocks.

### Replay and out-of-order webhooks

Inbound PSP event IDs are stored as unique inbox records. Repeated events are acknowledged without repeating state changes. Old or contradictory provider events are ignored when they conflict with the current state machine.

Merchant webhook deliveries are signed, queued, retried with jitter, and dead-lettered after a bounded attempt count.

### Incomplete or inconsistent state

The reconciliation service compares local payments with processor records. The ledger verification endpoint recalculates account balances and proves that transfer totals and the global book net to zero.

## Core Architecture

```text
Client
  |
  | authenticated, rate-limited HTTP request
  v
FastAPI API
  |
  | idempotency + use-case transaction
  v
SQLAlchemy Unit of Work
  |
  | payment/refund/ledger/outbox writes
  v
Database
  |
  | SKIP LOCKED claims
  v
Background Worker
  |
  | bounded retries and circuit breaker
  v
Payment Provider
  |
  | signed asynchronous webhooks
  v
Inbound Webhook Handler
```

The API and worker share application containers and use cases. They do not contain separate copies of business rules.

## Technology Choices

| Choice | Reason |
|---|---|
| Python 3.11+ | Modern async support, type hints, and mature backend libraries |
| FastAPI | Typed schemas, OpenAPI, dependency injection, and ASGI support |
| SQLAlchemy 2.0 | Async database access and portable SQLAlchemy models |
| SQLite | Fast local setup and in-process integration testing |
| PostgreSQL | Row locking, unique constraints, and durable production persistence |
| Redis | Distributed cache, locks, and rate limiting |
| Pydantic | Request validation and environment configuration |
| structlog | Correlation-aware structured logging |
| Prometheus client | Operational metrics without a dedicated monitoring framework |
| HTTPX | Async provider and mock-PSP communication |
| Transactional outbox | Atomic business writes and asynchronous side effects |

## What This Project Demonstrates

- Backend system design rather than a collection of unrelated CRUD endpoints
- Domain-driven separation between API, application, domain, and infrastructure code
- Distributed-consistency patterns for at-least-once delivery and idempotent effects
- Double-entry accounting and financial invariants
- Concurrency control over money movement
- Security, observability, and recovery as first-class features
- Practical scaling decisions and explicit non-goals

## What It Does Not Claim

This is not a PCI-compliant card processor, a production bank integration, or a complete commercial payments service. It does not store real card details and does not provide real fund movement.

Before production use, it would additionally require:

- PCI-compliant tokenization and card data boundaries
- Real PSP credentials and provider contracts
- Secrets management and key rotation infrastructure
- Database migrations and backup/recovery procedures
- Deployment orchestration and queue infrastructure
- Security reviews, penetration testing, compliance controls, and legal review
- Region-specific settlement, tax, reporting, and fraud requirements

## Further Reading

- [`DESIGN_PRINCIPLES.md`](DESIGN_PRINCIPLES.md) explains the detailed architecture and trade-offs.
- [`INTERVIEW_FAQ.md`](INTERVIEW_FAQ.md) prepares for implementation and system-design interview questions.
