package com.ledgercore.outbox;

import com.ledgercore.journal.EntryResponse;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Records an event in the caller's transaction, so it exists exactly when the entry does. */
@Component
public class OutboxWriter {

    private final JdbcClient jdbc;
    private final JsonMapper json;

    OutboxWriter(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    // MANDATORY: writing an event outside the ledger transaction is a bug.
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(EntryResponse entry) {
        LedgerEvent event = LedgerEvent.of(UUID.randomUUID(), entry);
        jdbc.sql("""
                INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
                VALUES (?, 'JOURNAL_ENTRY', ?, ?, CAST(? AS JSONB))
                """)
                .param(event.eventId())
                .param(event.journalEntryId())
                .param(event.eventType())
                .param(json.writeValueAsString(event))
                .update();
    }
}
