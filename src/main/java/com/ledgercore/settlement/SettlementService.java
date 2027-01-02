package com.ledgercore.settlement;

import com.ledgercore.api.LedgerException;
import com.ledgercore.outbox.InvalidEventException;
import com.ledgercore.outbox.LedgerEvent;
import java.time.OffsetDateTime;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SettlementService {

    private final JdbcClient jdbc;

    SettlementService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Safe to repeat: the unique constraints turn a redelivery into a no-op. */
    @Transactional
    public void settle(LedgerEvent event) {
        int inserted = jdbc.sql("""
                INSERT INTO settlement_records (event_id, journal_entry_id, event_type)
                SELECT ?, id, ? FROM journal_entries WHERE id = ?
                ON CONFLICT DO NOTHING
                """)
                .param(event.eventId())
                .param(event.eventType())
                .param(event.journalEntryId())
                .update();
        if (inserted == 0 && !entryExists(event.journalEntryId())) {
            throw new InvalidEventException("No journal entry " + event.journalEntryId());
        }
    }

    @Transactional(readOnly = true)
    public SettlementResponse get(UUID journalEntryId) {
        return jdbc.sql("""
                SELECT s.event_id, s.settled_at
                  FROM journal_entries e
                  LEFT JOIN settlement_records s ON s.journal_entry_id = e.id
                 WHERE e.id = ?
                """)
                .param(journalEntryId)
                .query((rs, row) -> {
                    OffsetDateTime settledAt = rs.getObject("settled_at", OffsetDateTime.class);
                    return new SettlementResponse(journalEntryId,
                            settledAt == null ? SettlementStatus.PENDING : SettlementStatus.SETTLED,
                            rs.getObject("event_id", UUID.class),
                            settledAt == null ? null : settledAt.toInstant());
                })
                .optional()
                .orElseThrow(() -> LedgerException.entryNotFound(journalEntryId));
    }

    private boolean entryExists(UUID id) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM journal_entries WHERE id = ?)")
                .param(id)
                .query(Boolean.class)
                .single();
    }
}
