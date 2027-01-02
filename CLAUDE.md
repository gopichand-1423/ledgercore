# LedgerCore engineering rules

High-concurrency double-entry ledger and clearing engine.
Java 25, Spring Boot 4.2.1, PostgreSQL 16, Flyway, Maven.

## Commands
- `mvn -B verify`: unit tests (`*Test`, Surefire) and integration tests (`*IT`, Failsafe; needs Docker)
- `docker compose up -d`: local PostgreSQL, Redis, Kafka

## Money
- Amounts are `BIGINT` minor units (`long` in Java), always > 0, with an explicit `DEBIT`/`CREDIT`.
- Never `float` or `double`. Use `Math.addExact` and friends so overflow fails loudly.
- One currency per journal entry. FX goes through explicit clearing accounts.

## Ledger
- Entries are POSTED-only and immutable. Correct with a new reversing entry (`reverses_entry_id`).
- Insert an entry and all its lines in ONE database transaction.
- PostgreSQL is the final authority. Never weaken, disable or work around a constraint or trigger.
- `allow_negative` is true only for system, clearing and contra accounts.
- Balance sign: ASSET/EXPENSE = debits - credits; LIABILITY/EQUITY/REVENUE = credits - debits.

## Concurrency (Phase 1 onwards)
- Lock accounts with `SELECT ... FOR UPDATE` in one global order before posting.
- Order by id in SQL, or by canonical UUID string in Java. Do NOT use `UUID.compareTo`:
  it compares signed longs and disagrees with PostgreSQL's ordering.

- `PostingService` is the only write path into the ledger.
- `accounts.balance` is maintained by database triggers; application code never writes it.

## Idempotency (Phase 2 onwards)
- Journal writes require `Idempotency-Key` and go through `IdempotentRequests` then `IdempotentPosting`.
- Redis is the fast path only. `idempotency_keys`, written in the entry's transaction, is the guarantee.
- Never change the fingerprint encoding: fingerprints are stored permanently.

## Events (Phase 3 onwards)
- `PostingService` writes the outbox row in the entry's transaction. Nothing else publishes ledger events.
- `OutboxPublisher` claims rows with `FOR UPDATE SKIP LOCKED` and marks them only after the broker acknowledges.
- Delivery is at least once, so every consumer must be idempotent through a database constraint.
- One event per entry, keyed by entry id. No ordering is guaranteed between an entry and its reversal.

## Persistence
- Schema changes only through new Flyway migrations. Never edit an applied one.
- `ddl-auto=validate`, `open-in-view=false`.
- Ledger reads and writes use `JdbcClient` with explicit SQL, so lock and statement order are visible.

## Spring Boot 4 / Testcontainers 2
- Focused starters (`spring-boot-starter-webmvc`, `-flyway`, ...).
- `org.testcontainers:testcontainers-*` artifacts; `org.testcontainers.postgresql.PostgreSQLContainer`.
- Jackson 3 (`tools.jackson.*`), JUnit Jupiter 6.
- No H2 and no database mocks. Do not add `.devcontainer/`.

## Testing
- Every DB invariant has a test that proves rejection, asserting the SQLSTATE.
- Tests that depend on commit-time triggers must not be `@Transactional`.

## Reconciliation (Phase 4)
- Checks run in one `REPEATABLE READ, READ ONLY` transaction; results are written in another.
- Reconciliation only reports. It never repairs ledger data.
- `reconciliation_runs` and `reconciliation_findings` are append-only.
- Tests may bypass triggers to simulate corruption, and must restore what they change. Application code never does.

## Status
- [x] Phase 0: schema and database invariants
- [x] Phase 1: posting API and concurrency
- [x] Phase 2: idempotency
- [x] Phase 3: transactional outbox, Kafka, settlement
- [x] Phase 4: reconciliation, observability, end-to-end tests

## Process
- One phase at a time; the next starts only after CI is green.
