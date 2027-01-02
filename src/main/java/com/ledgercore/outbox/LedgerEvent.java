package com.ledgercore.outbox;

import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.LineDto;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * The message on the events topic. {@code journalEntryId} is the entry that was
 * just written; for a reversal, {@code reversesEntryId} names the original.
 */
public record LedgerEvent(UUID eventId, String eventType, UUID journalEntryId, UUID reversesEntryId,
        String currency, String description, Instant occurredAt, List<LineDto> lines) {

    public static final String POSTED = "JOURNAL_ENTRY_POSTED";
    public static final String REVERSED = "JOURNAL_ENTRY_REVERSED";

    static LedgerEvent of(UUID eventId, EntryResponse entry) {
        return new LedgerEvent(eventId, entry.reversesEntryId() == null ? POSTED : REVERSED, entry.id(),
                entry.reversesEntryId(), entry.currency(), entry.description(), entry.createdAt(), entry.lines());
    }
}
