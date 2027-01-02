package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.PostEntryRequest;
import com.ledgercore.outbox.OutboxPublisher;
import com.ledgercore.reconciliation.FindingType;
import com.ledgercore.reconciliation.ReconciliationFinding;
import com.ledgercore.reconciliation.ReconciliationReport;
import com.ledgercore.reconciliation.RunStatus;
import com.ledgercore.settlement.SettlementResponse;
import com.ledgercore.settlement.SettlementStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigInteger;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Both schedulers are off, so each test decides when events move and when
 * reconciliation runs. The corruption tests need the Testcontainers superuser.
 */
@TestPropertySource(properties = {
    "ledgercore.outbox.scheduling-enabled=false",
    "ledgercore.reconciliation.scheduling.enabled=false",
    "ledgercore.reconciliation.settlement-grace=5m"
})
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class LedgerReconciliationIT extends ApiTestSupport {

    private static final String RUNS = "/api/v1/reconciliation/runs";
    private static final Duration PATIENCE = Duration.ofSeconds(60);

    @Autowired
    OutboxPublisher publisher;

    @Autowired
    DataSource dataSource;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    MeterRegistry meters;

    @BeforeEach
    void deliverEverything() {
        publisher.publishPending();
        await().atMost(PATIENCE).until(() -> sql("""
                SELECT count(*) FROM outbox_events o
                 WHERE NOT EXISTS (SELECT 1 FROM settlement_records s WHERE s.journal_entry_id = o.aggregate_id)
                """).query(Long.class).single() == 0);
    }

    @Test
    @Order(1)
    void latestIsNotFoundBeforeAnyRun() {
        client.get().uri(RUNS + "/latest").exchange().expectStatus().isNotFound();
    }

    @Test
    void cleanLedgerPasses() {
        UUID from = fundedAsset(1_000);
        UUID to = account(AccountType.ASSET, false);
        EntryResponse first = post(entry(debit(to, 300), credit(from, 300)));
        post(entry(debit(to, 200), credit(from, 200)));
        EntryResponse reversal = reverse(first.id(), newKey());
        publisher.publishPending();
        awaitSettled(reversal.id());

        ReconciliationReport report = reconcile();

        assertThat(report.status()).isEqualTo(RunStatus.PASSED);
        assertThat(report.driftCount()).isZero();
        assertThat(report.findings()).isEmpty();
        assertThat(report.summary()).isEmpty();
        assertThat(report.accountsChecked()).isGreaterThanOrEqualTo(3);
        assertThat(report.entriesChecked()).isGreaterThanOrEqualTo(4);
        assertThat(fetch(RUNS + "/latest")).isEqualTo(report);
    }

    @Test
    void trackedBalanceDriftIsDetectedAndAudited() {
        UUID asset = fundedAsset(500);
        // The database refuses a direct write, so the corruption has to bypass triggers.
        assertSqlState("LC003", () -> sql("UPDATE accounts SET balance = balance + 7 WHERE id = ?")
                .param(asset).update());
        adjustBalanceBypassingTriggers(asset, 7);
        try {
            ReconciliationReport report = reconcile();

            assertThat(report.status()).isEqualTo(RunStatus.DRIFT_DETECTED);
            assertThat(report.driftCount()).isEqualTo(1);
            assertThat(report.findings()).singleElement().satisfies(finding -> {
                assertThat(finding.findingType()).isEqualTo(FindingType.ACCOUNT_BALANCE_DRIFT);
                assertThat(finding.entityId()).isEqualTo(asset);
                assertThat(finding.currency()).isEqualTo("INR");
                assertThat(finding.expectedValue()).isEqualTo(BigInteger.valueOf(500));
                assertThat(finding.actualValue()).isEqualTo(BigInteger.valueOf(507));
            });
            assertThat(fetch(RUNS + "/" + report.id())).isEqualTo(report);
        } finally {
            adjustBalanceBypassingTriggers(asset, -7);
        }
    }

    @Test
    void corruptLedgerLinesAreDetected() {
        UUID asset = account(AccountType.ASSET, "CHF", false);
        UUID entryId = UUID.randomUUID();
        // A lone CREDIT line, which every commit-time check would normally reject.
        inReplicaMode(() -> {
            sql("INSERT INTO journal_entries (id, currency, description) VALUES (?, 'CHF', 'corrupt')")
                    .param(entryId).update();
            sql("""
                    INSERT INTO ledger_lines (journal_entry_id, account_id, currency, direction, amount)
                    VALUES (?, ?, 'CHF', 'CREDIT', 50)
                    """).param(entryId).param(asset).update();
        });
        try {
            ReconciliationReport report = reconcile();

            assertThat(report.findings())
                    .extracting(ReconciliationFinding::findingType, ReconciliationFinding::entityId,
                            ReconciliationFinding::expectedValue, ReconciliationFinding::actualValue)
                    .containsExactlyInAnyOrder(
                            tuple(FindingType.TRIAL_BALANCE_DRIFT, null, number(0), number(50)),
                            tuple(FindingType.ENTRY_IMBALANCE, entryId, number(0), number(50)),
                            tuple(FindingType.ACCOUNT_BALANCE_DRIFT, asset, number(-50), number(0)),
                            tuple(FindingType.NEGATIVE_BALANCE_VIOLATION, asset, number(0), number(-50)));
        } finally {
            removeEntry(entryId);
        }
    }

    @Test
    void failedAndUnsettledEventsAreDetected() {
        UUID asset = account(AccountType.ASSET, false);
        UUID equity = account(AccountType.EQUITY, false);
        EntryResponse failed = post(entry(debit(asset, 1), credit(equity, 1)));
        EntryResponse lost = post(entry(debit(asset, 2), credit(equity, 2)));
        try {
            sql("UPDATE outbox_events SET status = 'FAILED', attempts = 10 WHERE aggregate_id = ?")
                    .param(failed.id()).update();
            // Marked as published but never sent, so no settlement can arrive.
            sql("UPDATE outbox_events SET status = 'PUBLISHED', published_at = now() WHERE aggregate_id = ?")
                    .param(lost.id()).update();

            // Still inside the grace window.
            assertThat(reconcile().findings())
                    .extracting(ReconciliationFinding::findingType)
                    .containsExactly(FindingType.OUTBOX_FAILED);

            sql("UPDATE outbox_events SET published_at = now() - INTERVAL '1 hour' WHERE aggregate_id = ?")
                    .param(lost.id()).update();

            assertThat(reconcile().findings())
                    .extracting(ReconciliationFinding::findingType, ReconciliationFinding::entityId)
                    .containsExactlyInAnyOrder(
                            tuple(FindingType.OUTBOX_FAILED, failed.id()),
                            tuple(FindingType.SETTLEMENT_MISSING, lost.id()));
        } finally {
            sql("DELETE FROM outbox_events WHERE aggregate_id IN (?, ?)")
                    .param(failed.id()).param(lost.id()).update();
        }
    }

    @Test
    void postingsDuringReconciliationCauseNoFalsePositives() throws Exception {
        UUID asset = account(AccountType.ASSET, false);
        UUID equity = account(AccountType.EQUITY, false);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = pool.submit(() -> {
                for (int i = 0; i < 100; i++) {
                    post(entry(debit(asset, 1), credit(equity, 1)));
                }
            });
            do {
                assertThat(reconcile().findings()).isEmpty();
            } while (!writer.isDone());
            writer.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void auditHistoryIsImmutableAndUnknownRunsAreNotFound() {
        reconcile();

        assertSqlState("LC003", () -> sql("UPDATE reconciliation_runs SET drift_count = 0").update());
        assertSqlState("LC003", () -> sql("DELETE FROM reconciliation_findings").update());
        client.get().uri(RUNS + "/{id}", UUID.randomUUID()).exchange().expectStatus().isNotFound();
    }

    @Test
    void healthAndMetricsAreExposed() {
        double before = meters.get("ledgercore.reconciliation.runs").tag("status", "PASSED").counter().count();

        reconcile();

        assertThat(meters.get("ledgercore.reconciliation.runs").tag("status", "PASSED").counter().count())
                .isEqualTo(before + 1);
        assertThat(meters.get("ledgercore.reconciliation.drift").gauge().value()).isZero();
        client.get().uri("/actuator/health").exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP");
        client.get().uri("/actuator/metrics/ledgercore.reconciliation.runs").exchange()
                .expectStatus().isOk();
    }

    @Test
    void endToEnd() {
        UUID from = fundedAsset(1_000);
        UUID to = account(AccountType.ASSET, false);
        PostEntryRequest transfer = entry(debit(to, 400), credit(from, 400));
        String key = newKey();

        EntryResponse posted = postWithKey(transfer, key);
        assertThat(postWithKey(transfer, key)).isEqualTo(posted);
        publisher.publishPending();
        awaitSettled(posted.id());

        String reversalKey = newKey();
        EntryResponse reversal = reverse(posted.id(), reversalKey);
        assertThat(reverse(posted.id(), reversalKey)).isEqualTo(reversal);
        publisher.publishPending();
        awaitSettled(reversal.id());

        assertThat(balance(from)).isEqualTo(1_000);
        assertThat(balance(to)).isZero();
        assertThat(reconcile().status()).isEqualTo(RunStatus.PASSED);
    }

    // ---- helpers -----------------------------------------------------------

    private ReconciliationReport reconcile() {
        return client.post().uri(RUNS)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(ReconciliationReport.class)
                .returnResult().getResponseBody();
    }

    private ReconciliationReport fetch(String uri) {
        return client.get().uri(uri)
                .exchange()
                .expectStatus().isOk()
                .expectBody(ReconciliationReport.class)
                .returnResult().getResponseBody();
    }

    private EntryResponse postWithKey(PostEntryRequest request, String key) {
        return client.post().uri(ENTRIES)
                .header(KEY_HEADER, key)
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(EntryResponse.class)
                .returnResult().getResponseBody();
    }

    private EntryResponse reverse(UUID entryId, String key) {
        return client.post().uri(ENTRIES + "/{id}/reverse", entryId)
                .header(KEY_HEADER, key)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(EntryResponse.class)
                .returnResult().getResponseBody();
    }

    private void awaitSettled(UUID entryId) {
        await().atMost(PATIENCE).until(() -> client.get().uri(ENTRIES + "/{id}/settlement", entryId)
                .exchange()
                .expectStatus().isOk()
                .expectBody(SettlementResponse.class)
                .returnResult().getResponseBody().status() == SettlementStatus.SETTLED);
    }

    /** SET LOCAL ends with the transaction, so no pooled connection keeps the setting. */
    private void inReplicaMode(Runnable work) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            sql("SET LOCAL session_replication_role = replica").update();
            work.run();
        });
    }

    private void adjustBalanceBypassingTriggers(UUID account, long delta) {
        inReplicaMode(() -> sql("UPDATE accounts SET balance = balance + ? WHERE id = ?")
                .param(delta).param(account).update());
    }

    /** Test cleanup only: the immutability triggers are ENABLE ALWAYS and must be restored as such. */
    private void removeEntry(UUID entryId) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            sql("ALTER TABLE ledger_lines DISABLE TRIGGER trg_ledger_lines_immutable").update();
            sql("ALTER TABLE journal_entries DISABLE TRIGGER trg_journal_entries_immutable").update();
            sql("DELETE FROM ledger_lines WHERE journal_entry_id = ?").param(entryId).update();
            sql("DELETE FROM journal_entries WHERE id = ?").param(entryId).update();
            sql("ALTER TABLE ledger_lines ENABLE ALWAYS TRIGGER trg_ledger_lines_immutable").update();
            sql("ALTER TABLE journal_entries ENABLE ALWAYS TRIGGER trg_journal_entries_immutable").update();
        });
    }

    private static BigInteger number(long value) {
        return BigInteger.valueOf(value);
    }

    private JdbcClient.StatementSpec sql(String statement) {
        return JdbcClient.create(dataSource).sql(statement);
    }

    private static void assertSqlState(String state, Runnable statement) {
        assertThatThrownBy(statement::run)
                .rootCause()
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(state));
    }
}
