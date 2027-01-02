package com.ledgercore.journal;

import com.ledgercore.api.LedgerException;
import com.ledgercore.idempotency.StoredResponse;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * The PostgreSQL side of idempotency: at most one journal entry per key, even
 * without Redis. Wraps {@link PostingService}, which joins this transaction and
 * remains the only code that writes the ledger.
 */
@Service
public class IdempotentPosting {

    private record Recorded(String fingerprint, UUID entryId) {
    }

    private final JdbcClient jdbc;
    private final PostingService posting;
    private final JsonMapper json;

    IdempotentPosting(JdbcClient jdbc, PostingService posting, JsonMapper json) {
        this.jdbc = jdbc;
        this.posting = posting;
        this.json = json;
    }

    // READ COMMITTED: after waiting for the lock, the lookup must see the winner's row.
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public StoredResponse execute(String key, String fingerprint, Supplier<EntryResponse> write) {
        // Serialises same-key requests until commit. Always taken before any account lock.
        jdbc.sql("SELECT 1 FROM (SELECT pg_advisory_xact_lock(hashtextextended(?, 0))) AS held")
                .param(key)
                .query(Integer.class)
                .single();

        Optional<Recorded> recorded = jdbc.sql("""
                SELECT request_fingerprint, journal_entry_id
                  FROM idempotency_keys WHERE idempotency_key = ?
                """)
                .param(key)
                .query((rs, row) -> new Recorded(
                        rs.getString("request_fingerprint"),
                        rs.getObject("journal_entry_id", UUID.class)))
                .optional();

        if (recorded.isPresent()) {
            if (!recorded.get().fingerprint().equals(fingerprint)) {
                throw LedgerException.idempotencyKeyReuse();
            }
            // Entries are immutable, so this rebuilds the original response.
            return created(posting.get(recorded.get().entryId()), true);
        }

        EntryResponse entry = write.get();
        jdbc.sql("""
                INSERT INTO idempotency_keys (idempotency_key, request_fingerprint, journal_entry_id)
                VALUES (?, ?, ?)
                """)
                .param(key)
                .param(fingerprint)
                .param(entry.id())
                .update();
        return created(entry, false);
    }

    private StoredResponse created(EntryResponse entry, boolean replayed) {
        return new StoredResponse(HttpStatus.CREATED.value(), "/api/v1/journal-entries/" + entry.id(),
                json.writeValueAsString(entry), replayed);
    }
}
