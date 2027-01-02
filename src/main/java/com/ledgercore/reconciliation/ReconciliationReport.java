package com.ledgercore.reconciliation;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** {@code summary} counts findings by type; {@code driftCount} is the total. */
public record ReconciliationReport(UUID id, Instant startedAt, Instant completedAt, RunStatus status,
        long accountsChecked, long entriesChecked, long driftCount, Map<String, Long> summary,
        List<ReconciliationFinding> findings) {
}
