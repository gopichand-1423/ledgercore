package com.ledgercore.reconciliation;

import com.ledgercore.api.LedgerException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/**
 * Verifies the ledger's invariants independently of the triggers that enforce them.
 * All checks read one REPEATABLE READ, READ ONLY snapshot, so a posting that commits
 * while they run is seen by all of them or by none. The result is then written in a
 * second transaction. Reconciliation reports drift and never repairs it.
 */
@Service
@EnableConfigurationProperties(ReconciliationProperties.class)
public class ReconciliationService {

    private record Finding(FindingType type, UUID entityId, String currency, BigInteger expected,
            BigInteger actual, String details) {
    }

    private record Snapshot(OffsetDateTime startedAt, long accounts, long entries, List<Finding> findings) {
    }

    private final JdbcClient jdbc;
    private final ReconciliationProperties properties;
    private final JsonMapper json;
    private final TransactionTemplate readSnapshot;
    private final TransactionTemplate write;

    private final Counter passedRuns;
    private final Counter driftRuns;
    private final Counter errorRuns;
    private final Counter detectedDrift;
    private final AtomicLong latestDrift = new AtomicLong();

    ReconciliationService(JdbcClient jdbc, ReconciliationProperties properties, JsonMapper json,
            PlatformTransactionManager transactionManager, MeterRegistry meters) {
        this.jdbc = jdbc;
        this.properties = properties;
        this.json = json;

        this.readSnapshot = new TransactionTemplate(transactionManager);
        this.readSnapshot.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readSnapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.readSnapshot.setReadOnly(true);

        this.write = new TransactionTemplate(transactionManager);
        this.write.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.write.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);

        this.passedRuns = runCounter(meters, RunStatus.PASSED.name());
        this.driftRuns = runCounter(meters, RunStatus.DRIFT_DETECTED.name());
        this.errorRuns = runCounter(meters, "ERROR");
        this.detectedDrift = Counter.builder("ledgercore.reconciliation.drift.detected")
                .description("Findings recorded since startup")
                .register(meters);
        Gauge.builder("ledgercore.reconciliation.drift", latestDrift, AtomicLong::get)
                .description("Findings in the latest run by this instance")
                .register(meters);
    }

    /** Runs every check, persists the outcome and returns it. */
    public ReconciliationReport run() {
        try {
            Snapshot snapshot = readSnapshot.execute(status -> inspect());
            ReconciliationReport report = write.execute(status -> save(snapshot));
            (report.status() == RunStatus.PASSED ? passedRuns : driftRuns).increment();
            detectedDrift.increment(report.driftCount());
            latestDrift.set(report.driftCount());
            return report;
        } catch (RuntimeException e) {
            errorRuns.increment();
            throw e;
        }
    }

    @Transactional(readOnly = true)
    public ReconciliationReport get(UUID id) {
        return find(id);
    }

    @Transactional(readOnly = true)
    public ReconciliationReport latest() {
        UUID id = jdbc.sql("SELECT id FROM reconciliation_runs ORDER BY started_at DESC, completed_at DESC, id LIMIT 1")
                .query(UUID.class)
                .optional()
                .orElseThrow(LedgerException::noReconciliationRuns);
        return find(id);
    }

    private static Counter runCounter(MeterRegistry meters, String status) {
        return Counter.builder("ledgercore.reconciliation.runs")
                .description("Reconciliation runs by outcome")
                .tag("status", status)
                .register(meters);
    }

    // ---- checks ------------------------------------------------------------

    private Snapshot inspect() {
        // Explicit, and before the first query, so the guarantee does not depend on driver settings.
        jdbc.sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY").update();

        OffsetDateTime startedAt = jdbc.sql("SELECT transaction_timestamp()")
                .query((rs, row) -> rs.getObject(1, OffsetDateTime.class))
                .single();
        List<Finding> findings = new ArrayList<>();
        findings.addAll(trialBalance());
        findings.addAll(entryBalance());
        findings.addAll(accountBalances());
        findings.addAll(delivery());
        return new Snapshot(startedAt, count("SELECT count(*) FROM accounts"),
                count("SELECT count(*) FROM journal_entries"), findings);
    }

    private List<Finding> trialBalance() {
        return jdbc.sql("""
                SELECT currency,
                       COALESCE(sum(amount) FILTER (WHERE direction = 'DEBIT'), 0)  AS debits,
                       COALESCE(sum(amount) FILTER (WHERE direction = 'CREDIT'), 0) AS credits
                  FROM ledger_lines
                 GROUP BY currency
                HAVING COALESCE(sum(amount) FILTER (WHERE direction = 'DEBIT'), 0)
                    <> COALESCE(sum(amount) FILTER (WHERE direction = 'CREDIT'), 0)
                """)
                .query((rs, row) -> new Finding(FindingType.TRIAL_BALANCE_DRIFT, null, rs.getString("currency"),
                        integer(rs, "debits"), integer(rs, "credits"),
                        "Total debits (expected) differ from total credits (actual)"))
                .list();
    }

    private List<Finding> entryBalance() {
        return jdbc.sql("""
                SELECT e.id, e.currency, count(l.id) AS line_count,
                       COALESCE(sum(l.amount) FILTER (WHERE l.direction = 'DEBIT'), 0)  AS debits,
                       COALESCE(sum(l.amount) FILTER (WHERE l.direction = 'CREDIT'), 0) AS credits
                  FROM journal_entries e
                  LEFT JOIN ledger_lines l ON l.journal_entry_id = e.id
                 GROUP BY e.id, e.currency
                HAVING count(l.id) < 2
                    OR COALESCE(sum(l.amount) FILTER (WHERE l.direction = 'DEBIT'), 0)
                    <> COALESCE(sum(l.amount) FILTER (WHERE l.direction = 'CREDIT'), 0)
                """)
                .query((rs, row) -> new Finding(FindingType.ENTRY_IMBALANCE, rs.getObject("id", UUID.class),
                        rs.getString("currency"), integer(rs, "debits"), integer(rs, "credits"),
                        "Entry has " + rs.getLong("line_count")
                                + " line(s); debits are expected, credits are actual"))
                .list();
    }

    /** One pass over the lines serves both the drift check and the non-negative policy. */
    private List<Finding> accountBalances() {
        List<Finding> findings = new ArrayList<>();
        jdbc.sql("""
                SELECT id, currency, allow_negative, tracked, derived
                  FROM (SELECT a.id, a.currency, a.allow_negative, a.balance AS tracked,
                               COALESCE(sum(CASE
                                   WHEN (l.direction = 'DEBIT') = (a.account_type IN ('ASSET', 'EXPENSE'))
                                   THEN l.amount ELSE -l.amount END), 0) AS derived
                          FROM accounts a
                          LEFT JOIN ledger_lines l ON l.account_id = a.id
                         GROUP BY a.id) AS balances
                 WHERE tracked <> derived
                    OR (NOT allow_negative AND (tracked < 0 OR derived < 0))
                """)
                .query(rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    String currency = rs.getString("currency");
                    BigInteger tracked = integer(rs, "tracked");
                    BigInteger derived = integer(rs, "derived");
                    if (!tracked.equals(derived)) {
                        findings.add(new Finding(FindingType.ACCOUNT_BALANCE_DRIFT, id, currency, derived, tracked,
                                "Tracked balance differs from the balance derived from ledger lines"));
                    }
                    BigInteger lowest = tracked.min(derived);
                    if (!rs.getBoolean("allow_negative") && lowest.signum() < 0) {
                        findings.add(new Finding(FindingType.NEGATIVE_BALANCE_VIOLATION, id, currency,
                                BigInteger.ZERO, lowest,
                                "Negative balance on an account that does not allow it (tracked " + tracked
                                        + ", derived " + derived + ")"));
                    }
                });
        return findings;
    }

    private List<Finding> delivery() {
        return jdbc.sql("""
                SELECT o.id AS event_id, o.aggregate_id, o.status, o.attempts, o.published_at, e.currency
                  FROM outbox_events o
                  LEFT JOIN journal_entries e ON e.id = o.aggregate_id
                 WHERE o.status = 'FAILED'
                    OR (o.status = 'PUBLISHED'
                        AND o.published_at < now() - ? * INTERVAL '1 millisecond'
                        AND NOT EXISTS (SELECT 1 FROM settlement_records s
                                         WHERE s.journal_entry_id = o.aggregate_id))
                 ORDER BY o.created_at, o.id
                """)
                .param(properties.settlementGrace().toMillis())
                .query((rs, row) -> {
                    boolean failed = "FAILED".equals(rs.getString("status"));
                    String event = "Outbox event " + rs.getObject("event_id", UUID.class);
                    String details = failed
                            ? event + " FAILED after " + rs.getInt("attempts") + " attempt(s)"
                            : event + " was published at "
                                    + rs.getObject("published_at", OffsetDateTime.class).toInstant()
                                    + " but is not settled";
                    return new Finding(failed ? FindingType.OUTBOX_FAILED : FindingType.SETTLEMENT_MISSING,
                            rs.getObject("aggregate_id", UUID.class), rs.getString("currency"), null, null, details);
                })
                .list();
    }

    private long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }

    // ---- persistence -------------------------------------------------------

    private ReconciliationReport save(Snapshot snapshot) {
        UUID runId = UUID.randomUUID();
        List<Finding> findings = snapshot.findings();
        Map<String, Long> summary = new TreeMap<>();
        findings.forEach(finding -> summary.merge(finding.type().name(), 1L, Long::sum));
        RunStatus status = findings.isEmpty() ? RunStatus.PASSED : RunStatus.DRIFT_DETECTED;

        jdbc.sql("""
                INSERT INTO reconciliation_runs (id, started_at, completed_at, status,
                        accounts_checked, entries_checked, drift_count, summary)
                VALUES (?, ?, clock_timestamp(), ?, ?, ?, ?, CAST(? AS JSONB))
                """)
                .param(runId)
                .param(snapshot.startedAt())
                .param(status.name())
                .param(snapshot.accounts())
                .param(snapshot.entries())
                .param((long) findings.size())
                .param(json.writeValueAsString(summary))
                .update();
        for (Finding finding : findings) {
            jdbc.sql("""
                    INSERT INTO reconciliation_findings (run_id, finding_type, entity_id, currency,
                            expected_value, actual_value, details)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """)
                    .param(runId)
                    .param(finding.type().name())
                    .param(finding.entityId())
                    .param(finding.currency())
                    .param(decimal(finding.expected()))
                    .param(decimal(finding.actual()))
                    .param(finding.details())
                    .update();
        }
        // Read back, so the response is identical to a later GET.
        return find(runId);
    }

    private ReconciliationReport find(UUID runId) {
        List<ReconciliationFinding> findings = jdbc.sql("""
                SELECT id, finding_type, entity_id, currency, expected_value, actual_value, details, created_at
                  FROM reconciliation_findings
                 WHERE run_id = ?
                 ORDER BY finding_type, currency, entity_id, id
                """)
                .param(runId)
                .query((rs, row) -> new ReconciliationFinding(
                        rs.getObject("id", UUID.class),
                        FindingType.valueOf(rs.getString("finding_type")),
                        rs.getObject("entity_id", UUID.class),
                        rs.getString("currency"),
                        integer(rs, "expected_value"),
                        integer(rs, "actual_value"),
                        rs.getString("details"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant()))
                .list();
        return jdbc.sql("""
                SELECT started_at, completed_at, status, accounts_checked, entries_checked, drift_count,
                       summary::text AS summary
                  FROM reconciliation_runs WHERE id = ?
                """)
                .param(runId)
                .query((rs, row) -> new ReconciliationReport(
                        runId,
                        rs.getObject("started_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("completed_at", OffsetDateTime.class).toInstant(),
                        RunStatus.valueOf(rs.getString("status")),
                        rs.getLong("accounts_checked"),
                        rs.getLong("entries_checked"),
                        rs.getLong("drift_count"),
                        json.readValue(rs.getString("summary"), new TypeReference<Map<String, Long>>() {
                        }),
                        findings))
                .optional()
                .orElseThrow(() -> LedgerException.reconciliationRunNotFound(runId));
    }

    private static BigInteger integer(ResultSet rs, String column) throws SQLException {
        BigDecimal value = rs.getBigDecimal(column);
        return value == null ? null : value.toBigIntegerExact();
    }

    private static BigDecimal decimal(BigInteger value) {
        return value == null ? null : new BigDecimal(value);
    }
}
