# Interview FAQ

This FAQ describes the payment orchestration platform, the engineering decisions behind it, and questions likely to arise in a system-design or backend interview.

## 1. What does this project do?

It is a backend payment orchestration service built with FastAPI. It creates and manages payments, authorizations, captures, cancellations, refunds, settlements, reconciliation, merchant webhooks, and a double-entry ledger.

It also includes a mock PSP and background worker for local end-to-end testing.

## 2. What problem does it solve?

It models the reliability problems that occur after a customer submits a payment:

- HTTP retries can duplicate writes
- provider calls can fail or return late
- workers can crash after a database commit but before a side effect
- webhooks can arrive twice or out of order
- concurrent requests can capture or refund the same money twice
- accounting records can drift from payment state

The project uses idempotency, outbox messaging, locks, state machines, and ledger invariants to address those problems.

## 3. What are the main components?

- `payments/api`: FastAPI routes, authentication, request schemas, and middleware
- `payments/application`: use cases, provider dispatch, refunds, ledger, reconciliation, risk, and idempotency
- `payments/domain`: money, state machine, events, enums, and domain exceptions
- `payments/infrastructure`: SQLAlchemy repositories, unit of work, Redis, provider client, security, and metrics
- `payments/worker`: outbox dispatcher, webhook delivery, and stale-work sweeper
- `mock_psp`: deterministic processor implementation used for local and smoke testing

## 4. How is a payment request processed?

1. Authentication and scope checks run.
2. The API validates the payload and converts decimal money to minor units.
3. A risk decision is evaluated.
4. The idempotency service inserts or retrieves the logical request result.
5. A payment row and any initial event are written in one database transaction.
6. The worker claims an outbox event.
7. The worker calls the PSP with a provider idempotency key.
8. The worker locks the payment again and applies the result.
9. A capture posts ledger entries and public events in the same transaction.
10. Signed merchant webhooks are delivered asynchronously.

## 5. How does idempotency work?

There are three levels:

- API idempotency: `Idempotency-Key` identifies a logical request for a merchant and scope.
- Provider idempotency: derived keys such as `auth_<payment_id>` and `ref_<refund_id>` prevent provider retries from duplicating charges.
- Effect idempotency: unique database constraints and state-machine guards prevent a retried handler from changing the same state twice.

The idempotency record is inserted in the same transaction as the business write. On success, payment and idempotency record commit together. On failure, both roll back.

Repeated identical requests return the saved response and set `Idempotency-Replayed: true`. Reusing a key with a different request body returns `422 idempotency_key_reuse`.

## 6. Is this exactly-once processing?

The system does not claim exactly-once HTTP or exactly-once network delivery. It provides exactly-once effects through idempotency and state-machine guards while allowing at-least-once processing.

A network retry may deliver or process the same event more than once, but the resulting charge, ledger movement, and state transition are protected against duplication.

## 7. How does the system prevent concurrent captures?

The capture path executes `SELECT ... FOR UPDATE` on the payment row before reading status and consulting the state machine. The second request waits, then sees the updated status and rejects the transition as illegal.

The database row is also versioned. The optimistic version provides a second signal for stale writers.

## 8. Why is the network call outside the database transaction?

Holding a row lock during a slow PSP call can tie up a database connection and turn provider latency into a database outage. The worker therefore uses three short steps:

1. Claim the work and commit the lease.
2. Call the PSP without an open transaction.
3. Lock the payment again and apply the result atomically.

If the process dies between step 2 and step 3, the sweeper can requeue the work. The provider idempotency key ensures replay is free of duplicate charges.

## 9. Why use a transactional outbox instead of publishing directly?

Direct publication has a distributed-transaction problem: the database commit and broker event can succeed in opposite combinations. A transaction outbox stores business changes and outbox events in the same database transaction.

The worker claims pending rows and retries them. This provides durable delivery and visible operational data without introducing Kafka or another broker for the initial implementation.

## 10. How are money values represented?

API requests use decimal strings, such as `"10.50"`. The API converts those values to integer minor units, such as `1050` for USD.

Database columns use `BIGINT`. Floating-point values are not used in financial calculations. ISO 4217 exponents determine precision, so JPY has zero decimal places and KWD has three.

## 11. How does the fee model work?

Capture fees are calculated from basis points plus a fixed minor-unit component. For example, a 10.50 USD capture with 290 basis points plus 30 minor units produces a 60 minor-unit fee.

The fee is posted as a ledger credit to the fee account. Refunds reverse a proportionate amount of the original fee without recomputing it using a potentially changed configuration.

## 12. How does the double-entry ledger work?

Every ledger transfer contains debit and credit entries whose amounts sum to zero. A capture, for example:

- debits the internal/processor account
- credits the merchant payable account
- credits the fee account

The ledger service checks:

1. every transfer is balanced;
2. the global net is zero;
3. cached account balances match entry sums.

Corrections are new entries rather than edits to historical entries.

## 13. What is the state machine?

Payment statuses are validated through a central transition table. A status is never assigned arbitrarily by a handler. Only valid operations such as capture, cancellation, provider failure, or refund can change state.

`failed` and `canceled` are terminal. Money can only leave through a refund of a successful or partially refunded payment, and only a successful capture creates payable and fee entries.

## 14. How do provider webhooks work?

Inbound PSP webhooks are signed using `HMAC-SHA256` over the raw body and timestamp. The signature is checked with constant-time comparison before parsing the event.

The PSP event ID is stored as a primary key. Duplicate events receive a successful response and do not change payment state again.

## 15. How do merchant webhooks work?

Merchant subscriptions receive signed outbound events queued in the transaction that creates the public event. The delivery worker sends events with bounded exponential backoff and full jitter.

After the configured maximum attempts, a delivery becomes dead-lettered and can be replayed by an administrator. A `410 Gone` response disables the subscription.

## 16. What happens if a webhook arrives before the payment exists?

The event is recorded as unmatched or ignored. It is not used to create or modify money from an unknown object.

Reconciliation catches discrepancies between local state and processor state. This prevents the webhook endpoint from returning repeated 500 responses forever to a provider that has no matching work.

## 17. How does the risk engine work?

The engine applies deterministic rules before provider dispatch:

- per-currency amount ceilings
- optional deny-list entries
- card or customer velocity limits
- decline-velocity escalation

The decision and reasons are stored on the payment row. A risk decline is a failed payment, not an HTTP-level fraud error, so it remains observable and idempotency preserves the original result.

## 18. How is authentication implemented?

API keys have a prefix and a full secret. The system looks up candidate keys by prefix and verifies a peppered SHA-256 hash.

Scopes include:

- `payments:read`
- `payments:write`
- `refunds:write`
- `ledger:read`
- `admin`

The secret is returned only once at creation. Keys can have expiry and revoked status.

## 19. Why use pessimistic locks instead of optimistic locking?

Payments are high-value, low-frequency decision points. Pessimistic locking makes concurrent operations serialize cleanly and avoids retry storms. The second writer sees the resulting state and receives a clear conflict or no-op.

The payment version is still maintained as an additional stale-write defense and audit signal.

## 20. How are retries implemented?

Outbox and delivery retries use full jitter. The delay is randomly selected between zero and an exponential ceiling. This avoids synchronized retry bursts across replicas.

The worker also has:

- maximum outbox attempts
- maximum webhook delivery attempts
- stale-payment and stale-refund detection
- stuck-outbox recovery
- circuit breaking for provider outages

## 21. What is the sweeper for?

The sweeper detects work abandoned due to process crashes or leases. It:

- requeues stale outbox work
- purges expired idempotency records
- requeues stale payments and refunds
- updates outbox, delivery, and stale-payment gauges

The distributed leader lock is only a coordination optimization. Database claims and state guards remain the correctness mechanism.

## 22. How does reconciliation work?

Reconciliation compares provider records with local payments over a configurable lookback period. It records a report and identifies missing, mismatched, or unexpected states.

Reconciliation is a safety net rather than the normal success path. Normal provider outcomes arrive through dispatch and webhooks.

## 23. How does settlement work?

Settlement checks the merchant's payable ledger balance, moves the payable amount to a settlement entry, and records the settlement reference. The merchant account is locked during the operation so concurrent settlement runs cannot both settle the same balance.

The settlement operation is idempotent through an idempotency key.

## 24. How would you scale this system?

The API can scale horizontally with a load balancer. The database remains the source of truth for payment decisions.

Workers can scale horizontally because they claim outbox rows with `FOR UPDATE SKIP LOCKED`, while the sweeper uses a distributed leader lock. PostgreSQL read replicas can handle reads if they remain consistent enough for the requested operation.

At higher volume:

- partition or archive outbox and ledger tables;
- move outbox publication to Kafka or a durable broker;
- shard webhook deliveries;
- use per-region payment ownership;
- move settlement reporting to dedicated data infrastructure.

## 25. What would you change for high throughput?

The first pressure point is likely database write contention or outbox polling rather than application CPU.

I would measure:

- transaction latency
- provider latency
- outbox lag
- lock waits
- ledger row contention
- webhook delivery queue depth

Then I would add PostgreSQL partitioning or broker-based outbox publication, increase worker replicas, and separate webhook and provider workers.

The hot-row model should remain one lock per payment rather than a global payment lock.

## 26. How does readiness differ from liveness?

Liveness reports whether the process is alive. Readiness reports whether it can serve work:

- database reachable
- cache reachable
- outbox not older than the readiness threshold

A readiness failure removes the instance from load-balancing but does not automatically kill it.

## 27. What observability is included?

- request IDs
- structured context-aware logs
- HTTP request count and latency
- provider call metrics
- outbox pending and lag gauges
- stale-payment gauge
- webhook dead-letter gauge
- liveness and readiness endpoints
- Prometheus metrics

IDs and URLs are kept out of metric labels to prevent cardinality and privacy issues.

## 28. What is the hardest bug this architecture prevents?

The strongest example is the duplicate capture:

1. A customer retries after a timeout.
2. Two capture requests arrive concurrently.
3. Both might believe the payment is authorized.
4. The database lock forces one decision first.
5. The second request rechecks state and rejects the illegal transition.

The architecture also prevents the ledger from being updated independently of payment state.

## 29. What failure could still require manual intervention?

A PSP could return a result that differs from the local state for too long, a webhook could remain unmatched, or reconciliation could find an unresolved record.

The system exposes reconciliation reports and ledger verification rather than silently overwriting state. A human or a future reconciliation worker must resolve that discrepancy.

## 30. What trade-offs were intentionally accepted?

- The API returns processing immediately instead of waiting for the PSP.
- A database table is used as an initial outbox instead of Kafka.
- Pessimistic row locks are used instead of optimistic-only writes.
- Fixed-window rate limiting is used instead of a more complex fairness algorithm.
- An in-process mock PSP is used instead of third-party sandbox credentials.
- Multi-region active-active payment writes are explicitly out of scope.

These choices keep the code small enough to understand while preserving the critical financial invariants.

## 31. What is the difference between the API and the worker?

The API accepts, validates, authenticates, and starts operations. The worker performs durable asynchronous work and retries.

Both construct services through the same `AppContainer` and shared application and domain logic. They do not implement independent state machines or ledger calculations.

## 32. How would you test this project?

The test strategy is based on:

- unit tests for money, state transitions, signatures, retry jitter, and circuit breaking;
- integration tests for API auth, idempotency, database writes, webhooks, and ledger invariants;
- a smoke test that launches the real ASGI app, worker, and mock PSP.

The smoke test uses temporary SQLite state and validates the payment through provider dispatch, ledger posting, refunding, reconciliation, and settlement.
