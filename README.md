# LedgerCore

[![CI](https://github.com/gopichand-1423/ledgercore/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/gopichand-1423/ledgercore/actions/workflows/ci.yml)

A double-entry ledger and clearing engine built so that money cannot be created, lost or posted twice, even under concurrency, retries and partial failure. PostgreSQL enforces the rules; the application gives clean errors, delivers events and audits the result.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|REST + Idempotency-Key| A[Spring Boot API]
    A -->|fast-path replay| R[(Redis)]
    A -->|entry + lines + key + outbox, one transaction| P[(PostgreSQL)]
    P --> O[Outbox relay]
    O -->|at least once| K[[Kafka]]
    K --> S[Settlement consumer]
    K -.unprocessable.-> D[[Dead-letter topic]]
    S -->|idempotent insert| P
    E[Reconciliation] -->|read-only snapshot| P
    E -->|append-only audit| P
```

## Core financial invariants

| Invariant | Enforced by |
|---|---|
| Debits equal credits, at least 2 lines per entry | Deferred constraint triggers |
| Posted entries are immutable; corrections are reversals | Triggers rejecting `UPDATE`, `DELETE`, `TRUNCATE` |
| An entry is reversed at most once | Unique constraint |
| One currency per entry, matching every account | Composite foreign keys |
| No negative balance unless the account allows it | Row locks and a commit-time trigger |
| A retried request never posts twice | `idempotency_keys`, written with the entry; Redis is only a cache |
| An event exists exactly when its entry does | Transactional outbox |
| A redelivered event settles once | Unique constraints |

Amounts are `BIGINT` minor units. No floating point is used.

## Reconciliation

Each run reads one `REPEATABLE READ, READ ONLY` snapshot, checks the invariants again from the raw rows, and stores the outcome. It reports drift and never repairs it.

| Finding | Meaning |
|---|---|
| `TRIAL_BALANCE_DRIFT` | Total debits differ from total credits in a currency |
| `ENTRY_IMBALANCE` | An entry is unbalanced or has fewer than 2 lines |
| `ACCOUNT_BALANCE_DRIFT` | Tracked balance differs from the balance derived from lines |
| `NEGATIVE_BALANCE_VIOLATION` | Negative balance where it is not allowed |
| `OUTBOX_FAILED` | An event exhausted its publish attempts |
| `SETTLEMENT_MISSING` | Published longer ago than the grace window, still unsettled |

Settings (under `ledgercore.reconciliation`): `scheduling.enabled` (`true`), `scheduling.interval` (`5m`), `settlement-grace` (`5m`).

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/accounts` | Create an account |
| `GET` | `/api/v1/accounts/{id}` | Account and balance |
| `POST` | `/api/v1/journal-entries` | Post an entry (`Idempotency-Key` required) |
| `GET` | `/api/v1/journal-entries/{id}` | Fetch an entry |
| `POST` | `/api/v1/journal-entries/{id}/reverse` | Reverse an entry (`Idempotency-Key` required) |
| `GET` | `/api/v1/journal-entries/{id}/settlement` | Settlement status |
| `POST` | `/api/v1/reconciliation/runs` | Reconcile now |
| `GET` | `/api/v1/reconciliation/runs/latest` | Most recent run |
| `GET` | `/api/v1/reconciliation/runs/{id}` | A past run and its findings |
| `GET` | `/actuator/health` | Health |
| `GET` | `/actuator/metrics/{name}` | `ledgercore.reconciliation.runs`, `.drift`, `.drift.detected` |

Errors use RFC 9457 problem details.

## Verification

`mvn -B clean verify` runs 89 unit and integration tests against real PostgreSQL 16 (with Flyway migrations), Redis, and Apache Kafka containers managed by Testcontainers:

- **Concurrency & row locking:** `LedgerConcurrencyIT` verifies race conditions on shared accounts without overdrafts or balance drift.
- **Idempotency:** `LedgerIdempotencyIT` verifies duplicate requests with the same `Idempotency-Key` never double-post, with or without Redis cache hits.
- **Outbox & settlement delivery:** `LedgerOutboxSchedulingIT` exercises transactional outbox polling, Kafka publication, and idempotent settlement.
- **Reconciliation auditing:** `LedgerReconciliationSchedulingIT` verifies read-only snapshot checks and drift reporting.
- **Fail-closed CI:** Maven Failsafe is configured with `failIfNoTests=true` so CI cannot pass if integration test discovery breaks.

## Quickstart

Requires JDK 25, Maven and Docker.

```bash
docker compose up -d        # PostgreSQL, Redis and Kafka for running the app
mvn spring-boot:run         # http://localhost:8080
mvn -B clean verify         # unit + Testcontainers integration suite (starts its own containers)
```

## Technology

Java 25, Spring Boot 4.2.1, PostgreSQL 16, Flyway, Redis, Apache Kafka, Micrometer, Testcontainers 2, JUnit 5.

## Limitations

- No authentication or authorisation. Do not expose the API or actuator publicly.
- Reconciliation scans the whole ledger each run; a large ledger would need incremental checkpoints.
- Each application instance runs its own reconciliation schedule.
- Settlement is recorded internally; there is no external clearing network.
