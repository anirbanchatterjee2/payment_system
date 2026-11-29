# Design Principles & Engineering Decisions

This document explains **why** the platform is shaped the way it is. It is the reference
an engineer reads before changing payment logic, and the record of which trade-offs were
made deliberately rather than accidentally.

> Scope: money movement. The failure modes here are not "the page renders slowly" — they
> are "the customer was charged twice" or "the merchant was never paid". Every principle
> below exists to make one of those outcomes structurally impossible.

---

## 1. The ten principles

| # | Principle | What it means here |
|---|---|---|
| 1 | **Never lose a state change** | Business writes and the jobs that follow from them commit in one transaction (transactional outbox). |
| 2 | **Never apply a state change twice** | Every side effect is idempotent: idempotency keys, unique constraints, state-machine guards. |
| 3 | **Money is an integer** | Amounts are minor units (`BIGINT`), never floats, never `NUMERIC` round-trips. |
| 4 | **One state machine, one truth** | Status transitions live in a single table; no service may assign a status directly. |
| 5 | **Serialise decisions, not work** | The row lock is taken *before* reading status; the network call happens *outside* any transaction. |
| 6 | **Books must balance, always** | Double-entry ledger; every movement nets to zero; an invariant checker runs on demand. |
| 7 | **Fail loudly, recover quietly** | Unknown work items are errors; duplicate work is a no-op; the sweeper repairs interrupted work. |
| 8 | **Defaults that survive production** | Secrets that refuse to boot, backoff with jitter, bounded retries, dead-letter queues. |
| 9 | **Observe before you optimise** | Correlation ids, structured logs, RED metrics, lag gauges — the incident tools ship with the code. |
| 10 | **The seams are the design** | Providers, caches and persistence are ports; swapping a PSP or a database is a class change. |

---

## 2. Architecture

```
                 ┌──────────────────────────────────────────────────────────────┐
   merchant ───► │  HTTP API (FastAPI)                                          │
   requests      │   auth → rate limit → idempotency → use case → serialise     │
                 └───────────────┬──────────────────────────────────────────────┘
                                 │  one transaction per request
                 ┌───────────────▼──────────────────────────────────────────────┐
                 │  PostgreSQL / SQLite                                         │
                 │   payments · refunds · ledger_* · idempotency_keys           │
                 │   outbox_events · webhook_deliveries · psp_events …          │
                 └───────────────┬──────────────────────────────────────────────┘
                                 │  claimed with FOR UPDATE SKIP LOCKED
        ┌────────────────────────┼───────────────────────────┐
        ▼                        ▼                           ▼
  outbox dispatcher        delivery worker              sweeper
  (internal.* topics)      (merchant webhooks)     (crash recovery, gauges)
        │                        │
        │  claim → call PSP → apply result (3 short transactions)
        ▼
  ┌──────────────────┐   signed webhooks    ┌──────────────────┐
  │  Payment provider│ ───────────────────► │  /v1/webhooks/psp │
  │  (mock or real)  │ ◄─────────────────── │  (HMAC verified)  │
  └──────────────────┘   outbound charges   └──────────────────┘
```

**Layering** (`payments/`):

| Layer | Contains | May depend on |
|---|---|---|
| `domain/` | enums, `Money`, state machine, errors, event vocabulary | nothing |
| `application/` | use cases, idempotency, risk, ledger, reconciliation, handlers | `domain` + ports |
| `infrastructure/` | SQLAlchemy, Redis, HTTP provider client, HMAC, metrics | `domain` |
| `api/` | FastAPI routers, schemas, auth, error envelope | `application` |

`domain/` has **zero infrastructure imports**, which is why the rules that matter can be
unit-tested in microseconds without a database.

---

## 3. Concurrency: the hardest part

### 3.1 Lock before you decide

Every mutating flow starts with `SELECT … FOR UPDATE` on the payment row, *then* re-reads
the status, *then* consults the state machine:

```python
payment = await repo.get(payment_id, for_update=True)   # serialise here
assert_can_perform(PaymentStatus(payment.status), "capture")
```

Two concurrent captures therefore cannot both succeed: the second blocks, re-reads, and
finds `succeeded` — where `capture` is no longer legal — and returns `409`.

### 3.2 Never hold a transaction across the network

`SELECT … FOR UPDATE` while calling a PSP would pin a connection for the duration of a
slow HTTP call and turn one slow processor into a database outage. The dispatch job is
deliberately three short transactions:

1. **claim** — lock, verify the action is still wanted, stamp a lease token, commit;
2. **call the provider** — no transaction open at all;
3. **apply** — lock again, write the outcome, release the lease, commit.

If the process dies between (2) and (3), the sweeper re-runs the job. Because the PSP
idempotency key is the payment id, the replay returns the *original* result instead of
creating a second charge.

### 3.3 Optimistic versioning as a second line of defence

`payments.version` is incremented on every mutation. It is not the primary concurrency
mechanism (pessimistic locks are), but it documents intent, surfaces stale writers, and
gives audit rows a monotonic sequence.

### 3.4 Deadlock avoidance

The ledger locks accounts in a **sorted order** (`account_type`, `owner_id`, `currency`),
never in arrival order. Opposite-direction transfers (capture vs. refund) would otherwise
be free to deadlock each other; with a total order they queue instead.

### 3.5 What we deliberately did *not* do

- **No distributed transaction / 2PC** across our database and the processor: the
  processor does not participate in our transaction. Instead: local transaction +
  at-least-once retry + idempotent application + reconciliation as the safety net.
- **No Kafka**: the outbox table *is* the queue. A table gives atomic enqueue with the
  business write, ordered per-aggregate processing, `SKIP LOCKED` fan-out, and an
  operational surface (SQL) everyone already knows. Moving to Kafka later is a
  publisher change behind `OutboxRepository`, not a rewrite.

---

## 4. Idempotency, at-least-once, and exactly-once *effects*

Three different problems, three different mechanisms — conflating them is the classic
mistake.

| Layer | Mechanism | Guarantee |
|---|---|---|
| Client → API | `Idempotency-Key` header + unique `(merchant, scope, key)` row **in the same transaction as the write** | one payment per logical request |
| API → PSP | Idempotency key derived from our ids (`auth_<payment_id>`, `ref_<refund_id>`) | one charge per payment, one refund per refund |
| Outbox → handlers | Unique constraints + state-machine guards | at-least-once delivery, exactly-once *effect* |
| PSP → us | PSP event id is the primary key of `psp_events` | replayed webhooks are answered `200` and ignored |
| Us → merchant | Unique `(subscription_id, event_id)` on `webhook_deliveries` | no duplicate deliveries from a re-run |

### Why the idempotency record shares the business transaction

Most implementations insert the idempotency record in its own transaction and flip it to
`in_progress`, then to `completed`. If the process dies in between, the record is stuck
`in_progress` forever and every retry returns `409` until a human intervenes.

Here the record is inserted inside a **savepoint of the business transaction**:

- request succeeds → record + payment commit together;
- request fails → the whole transaction rolls back, including the record, so the retry
  starts clean;
- concurrent duplicate → the unique index makes the second insert wait for the first to
  commit, then fail; we read the winner's stored response and replay it with
  `Idempotency-Replayed: true`;
- same key, **different** body → `422 idempotency_key_reuse`. Silently returning the old
  response here hides a client bug and is the single most common cause of "we created the
  wrong amount" reports.

### Backoff

Both the outbox and webhook delivery use **full jitter**: `random(0, min(cap, base·2^n))`.
Exponential backoff *without* jitter synchronises every replica into a retry thundering
herd exactly when the provider is already struggling.

---

## 5. Money

- **Storage**: `amount_minor BIGINT`. `10.50 USD` is `1050`. No float can ever touch it.
- **Transport**: decimal **strings** in JSON (`"amount": "10.50"`), converted once at the
  edge by `Money.from_string`, which uses the ISO 4217 exponent for the currency
  (USD → 2, JPY → 0, KWD → 3) and **rejects** excess precision instead of rounding it
  away silently.
- **Fees**: basis points + fixed component, computed with `Decimal` and `ROUND_HALF_UP`
  on integers. `290 bps of 1050 = 30`, `+30 fixed = 60`.
- **Splitting**: `Money.allocate()` distributes remainder minor units by largest
  remainder, so `100` split `[1,1,1]` is `[34, 33, 33]` — never three `33`s and a missing
  penny.
- **Currency mixing is impossible**: arithmetic across currencies raises; a ledger
  transfer must be single-currency (enforced).

---

## 6. The ledger

Standard debit/credit conventions, one currency per transfer:

| Account | Normal side | Represents |
|---|---|---|
| `internal` (asset) | Debit | cash held at the processor |
| `merchant` (liability) | Credit | funds owed to a connected merchant |
| `fee` (revenue) | Credit | platform revenue recognised |
| `suspense` | either | unexplained money pending investigation |

Capture of `A` with fee `F`:

```
DEBIT  internal   A        we now hold A
CREDIT merchant   A − F    we owe the merchant A − F
CREDIT fee          F      we recognised F of revenue
```

Refund reverses the same three legs, with the fee refunded **proportionally**
(`fee_minor × refund_minor / amount_minor`, floored so the sum of fee refunds can never
exceed the fee actually taken). Settlement pays out by debiting the merchant liability
and crediting internal cash.

**Invariants**, checked by `/v1/ledger/verify` and by tests:

1. every transfer's debits equal its credits;
2. the global net across all accounts is exactly `0`;
3. `account.balance_minor` always equals `SUM(entries)` for that account.

The ledger is **append-only**: corrections are new entries. `balance_minor` is a
denormalised cache that is only ever mutated inside the same transaction that appends the
entries, under the row lock — so it cannot drift.

**Sign convention**: balances are `debits − credits`. A merchant payable therefore shows
as a *negative* accounting balance, which is correct under double-entry; the API exposes
`payable_minor` (credit-normal) so callers see "what we owe you" as a positive number.

---

## 7. The state machine

```
processing ──► requires_action ──► processing ─┐
    │                                        ├──► authorized ──capture──► succeeded
    ├──► authorized (manual capture) ─────────┘          │                  │
    ├──► succeeded (automatic capture) ◄─────────────────┘                  │
    ├──► failed            (terminal)                                       ▼
    └──► canceled          (terminal)                    partially_refunded ──► refunded
```

Rules encoded in `payments/domain/state_machine.py`:

- transitions are a **table**, not scattered `if`s — adding a status is a one-line change
  that the compiler will chase everywhere;
- `failed` and `canceled` are **absorbing**: nothing resurrects them;
- money can only move out of `succeeded` / `partially_refunded` (`refund` guard) or into
  `succeeded` from `authorized` (`capture` guard);
- a **stale or out-of-order provider webhook** (e.g. `charge.succeeded` arriving after the
  payment is already `refunded`) is logged and ignored rather than raising: we never move
  a payment backwards, and reconciliation — not a 500 on the webhook endpoint — is how
  genuine discrepancies surface. The processor would otherwise retry forever.

Every status change emits a typed event from `PAYMENT_STATUS_EVENTS`, so the outbound
webhook vocabulary can never drift from the state machine.

---

## 8. Webhooks

**Inbound (processor → us)**: `X-Signature: t=<unix>,v1=<hmac-sha256(t + "." + raw_body)>`.

- the **raw** bytes are signed — re-serialising a parsed dict would change key order and
  break signatures;
- the timestamp is inside the signed material and checked against a tolerance window
  (300 s), so a captured request cannot be replayed later;
- comparison is `hmac.compare_digest` (constant time);
- the PSP event id is the primary key of `psp_events`, so duplicates are answered `200`
  without touching a payment;
- verification failure is `400 invalid_signature` — *before* any parsing of intent.

**Outbound (us → merchant)**: same signature format, so operators learn one convention.
Deliveries are queued in the same transaction as the event, then sent asynchronously with
backoff; after `delivery_max_attempts` they are **dead-lettered** (retrievable and
replayable via `POST /v1/webhook-deliveries/{id}/redeliver`). A `410 Gone` from a
subscriber disables the subscription automatically. There is no `4xx` retry loop for a
subscriber who has told us to stop.

---

## 9. Risk and fraud controls

A deliberately small, deterministic rules engine that runs **before** the processor:

- per-currency amount ceilings;
- deny-list lookup (a Redis/cache key an operator can set);
- velocity: N attempts per customer / per card token per window — this is what stops
  card-testing bots;
- decline-velocity: a customer whose cards keep declining gets escalated to `review`.

Decisions are stored **on the payment row** (`risk_decision`, `risk_reasons`) so support
can answer "why was this declined?" without reading logs. A risk decline is recorded as a
`failed` payment attempt rather than an HTTP error: it is a business outcome, it belongs
in the audit trail, and it makes the idempotency contract hold (a retry returns the same
failed attempt rather than creating a new one).

---

## 10. Security

- **API keys**: `ak_{live|test}_{48 hex}` = 192 bits of CSPRNG entropy. We store
  `SHA-256(pepper + key)` — nothing to brute-force, and a leaked database alone is not
  enough to forge a key (the pepper is a separate secret). Lookup narrows by prefix, then
  a constant-time compare runs over all candidates (no timing signal).
- **Scopes**: `payments:read`, `payments:write`, `refunds:write`, `ledger:read`, `admin`,
  enforced per endpoint; `403 insufficient_scope` names the missing scope.
- **Rotation**: keys carry an expiry and can be revoked; the secret is returned exactly
  once, at creation.
- **Secrets in config**: production refuses to boot while any `dev-only-*` default is
  present (`Settings.assert_secrets_are_safe()`), turning a misconfiguration into a failed
  deploy instead of a silently unsigned webhook stream.
- **Log hygiene**: `redact()` scrubs candidate PANs and key material from log lines;
  metrics never carry ids or URLs as labels (cardinality + privacy).
- **Body limits, CORS allow-list, non-root container user, no credentials in URLs.**

---

## 11. Observability

| Signal | Purpose |
|---|---|
| `X-Request-ID` on every response (inbound id honoured) | one id ties the HTTP request, its logs and the payment together |
| structlog JSON logs with contextvars | `request_id`, `payment_id`, `merchant_id` merged automatically |
| Prometheus RED metrics | request count/latency/in-flight by route+status |
| Pipeline gauges | `outbox_pending`, `outbox_lag_seconds`, `stale_processing`, `webhook_dead_letter` |
| Provider metrics | call latency and outcome by operation; circuit-breaker state |
| `/healthz` vs `/readyz` | liveness restarts; readiness withdraws the instance when DB/cache are down **or** the outbox lags > 120 s |

The lag gauge is the one that matters operationally: it is the difference between "the
API is fine" and "customers are not receiving confirmations".

---

## 12. Failure modes and how each is handled

| Failure | Behaviour |
|---|---|
| Client retries a POST (network blip) | idempotency key → same resource, `Idempotency-Replayed: true` |
| Two requests race with the same key | unique index serialises them; loser replays winner's response |
| Worker killed mid-claim | lease expires; sweeper re-queues; PSP idempotency key makes replay free |
| PSP returns 500 / times out | bounded retries with jitter, then outbox retry with backoff, then dead-letter |
| PSP is down entirely | circuit breaker opens → fail fast with `503 provider_unavailable` instead of piling on timeouts |
| Webhook delivered twice | `psp_events` PK → `200 duplicate`, no state change |
| Webhook arrives before we recorded the payment | logged as `ignored_unmatched`, event left unapplied, reconciliation catches it |
| Merchant endpoint is down for hours | backoff, then dead-letter, then manual replay; subscription auto-disabled on `410` |
| Duplicate outbox processing after a crash | handlers are idempotent; `(subscription_id, event_id)` unique |
| Two settlement runs race | merchant account row lock; the second sees a zero balance → `nothing_to_settle` |
| Ledger entry that does not balance | `ValidationError` before insert; `ledger/verify` + tests prove the global net is zero |
| Clock skew on signatures | tolerance window; only *future* timestamps beyond tolerance are rejected |
| Process dies during shutdown | graceful stop: loops finish their iteration, in-flight work gets a grace period |

---

## 13. Scaling path (what changes, and at what size)

| Constraint | Threshold | Answer |
|---|---|---|
| Single database write throughput | ~5–10 k writes/s | read replicas for `GET`s; the ledger and payments tables are already keyset-paginated, not `OFFSET` |
| Row contention on hot rows | one payment per row | already fine: contention is per-payment, not global |
| Outbox table growth | millions of rows/day | partition by `created_at`; publish to Kafka and keep the table as a log |
| Single worker process | CPU bound on JSON + HTTP | more replicas — every loop is safe to run N times (`SKIP LOCKED`, distributed lock for the sweeper) |
| Merchant/webhook fan-out | > 100 k subscriptions | move deliveries to a queue with per-tenant sharding |
| Ledger table size | years of entries | partition by month; balances already denormalised |
| Global latency | multi-region | active-active API per region with region-pinned payment ownership (never two writers for one payment) |

**Non-goals for now**: multi-region active-active writes, in-process payment sharding,
and a bespoke rules DSL for risk. Each has a clear trigger above.

---

## 14. Testing strategy

| Level | What it proves | Speed |
|---|---|---|
| Unit (`tests/unit`) | money maths, state machine, signatures, backoff, breaker, cache, fee rules | milliseconds, no I/O |
| Integration (`tests/integration`) | API contract, auth, idempotency, full pipeline, ledger invariants, webhook verification | seconds, in-process app + SQLite |
| Smoke (`scripts/smoke_test.py`) | the whole system end-to-end: API → outbox → provider → ledger → refunds → reconciliation → settlement | seconds |
| CI | lint, unit, integration (Postgres + Redis services), smoke | per push |

The smoke test boots the **real** ASGI app, the **real** worker loops and an in-process
mock PSP, so nothing is stubbed except the network boundary itself.

---

## 15. Trade-offs we accepted (and would defend)

1. **Sync API, async effects.** `POST /v1/payments` returns `201` with
   `status: processing` and an optional `?wait=true`. Pushing the PSP call into the
   request would be simpler but couples customer latency to processor latency and holds a
   database connection across the network. Webhooks + polling + `?wait=true` cover every
   caller's need.
2. **Table-as-queue over a broker.** Atomic enqueue, zero extra infrastructure, SQL
   visibility. Cost: polling instead of push, and table growth to manage. The interface
   (`OutboxRepository`) is broker-shaped, so the swap is localised.
3. **Pessimistic locks over optimistic-only.** Payment decisions are rare and short;
   a clean `409` beats retry storms and is far easier to reason about during an incident.
4. **Synchronous inbound webhook processing** with an inbox table, instead of a queue:
   the processor wants a fast 2xx, the work is idempotent and row-locked, and the audit
   row is written before any state changes.
5. **Fixed-window rate limiting** (one `INCR` + `EXPIRE`): cheap, global, and good enough
   to stop a runaway client. Stricter fairness belongs at the edge, where it already is.
6. **Recording risk declines as failed payments** rather than HTTP 4xx: auditability and a
   consistent idempotency contract beat a marginally more "correct" status code.

---

## 16. Change checklist

Before merging anything that touches money:

- [ ] Does it go through the state machine, or does it assign a status directly?
- [ ] Is the row locked *before* the decision, and is the network call outside the transaction?
- [ ] Is every side effect idempotent if the job runs twice?
- [ ] Does it post balanced ledger entries (or is it deliberately ledger-free)?
- [ ] Does it emit an event through `PAYMENT_STATUS_EVENTS` / the outbox?
- [ ] Is the new failure path bounded (max attempts → dead-letter → alert)?
- [ ] Does `/v1/ledger/verify` still return `ok: true`?
- [ ] Do the smoke test and integration suites still pass?
