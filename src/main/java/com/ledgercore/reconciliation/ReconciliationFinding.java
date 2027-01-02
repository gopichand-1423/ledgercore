package com.ledgercore.reconciliation;

import java.math.BigInteger;
import java.time.Instant;
import java.util.UUID;

/**
 * One broken invariant. {@code entityId} is the account or journal entry concerned
 * (null for a trial balance). Values are in minor units and null where they do not apply.
 */
public record ReconciliationFinding(UUID id, FindingType findingType, UUID entityId, String currency,
        BigInteger expectedValue, BigInteger actualValue, String details, Instant createdAt) {
}
