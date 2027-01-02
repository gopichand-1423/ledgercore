package com.ledgercore.settlement;

import java.time.Instant;
import java.util.UUID;

/** {@code eventId} and {@code settledAt} are null while PENDING. */
public record SettlementResponse(UUID journalEntryId, SettlementStatus status, UUID eventId, Instant settledAt) {
}
