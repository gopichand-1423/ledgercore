package com.ledgercore.idempotency;

import com.ledgercore.api.LedgerException;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Redis gate in front of a write: absent, IN_PROGRESS, COMPLETED.
 * Deliberately not transactional, so the action has committed before the record
 * becomes COMPLETED. Redis is the fast path; the action itself must be safe to
 * repeat, which the idempotency_keys table guarantees.
 */
@Component
public class IdempotentRequests {

    private static final Logger log = LoggerFactory.getLogger(IdempotentRequests.class);
    private static final Pattern VALID_KEY = Pattern.compile("[\\x21-\\x7E]{1,255}");

    private enum State {
        IN_PROGRESS, COMPLETED
    }

    /** {@code owner} makes each claim unique, so release cannot remove another request's claim. */
    private record Entry(State state, String fingerprint, String owner, StoredResponse response) {
    }

    private final IdempotencyStore store;
    private final JsonMapper json;

    IdempotentRequests(IdempotencyStore store, JsonMapper json) {
        this.store = store;
        this.json = json;
    }

    public StoredResponse execute(String key, String fingerprint, Supplier<StoredResponse> action) {
        requireValid(key);
        String claim = json.writeValueAsString(
                new Entry(State.IN_PROGRESS, fingerprint, UUID.randomUUID().toString(), null));

        Optional<String> existing;
        try {
            existing = store.claim(key, claim);
        } catch (DataAccessException e) {
            // Fail closed: without the gate, ask the caller to retry.
            log.error("Redis unavailable, refusing idempotent request", e);
            throw LedgerException.idempotencyUnavailable();
        }
        if (existing.isPresent()) {
            return replay(json.readValue(existing.get(), Entry.class), fingerprint);
        }

        StoredResponse response;
        try {
            response = action.get();
        } catch (RuntimeException | Error e) {
            // Safe even if the commit outcome is unknown: a retry finds the row in PostgreSQL.
            release(key, claim);
            throw e;
        }
        complete(key, fingerprint, response);
        return response;
    }

    private static StoredResponse replay(Entry entry, String fingerprint) {
        if (!entry.fingerprint().equals(fingerprint)) {
            throw LedgerException.idempotencyKeyReuse();
        }
        if (entry.state() == State.IN_PROGRESS) {
            throw LedgerException.requestInProgress();
        }
        return entry.response().asReplay();
    }

    private void complete(String key, String fingerprint, StoredResponse response) {
        try {
            store.complete(key, json.writeValueAsString(
                    new Entry(State.COMPLETED, fingerprint, null, response)));
        } catch (DataAccessException e) {
            // Already committed, so report success. PostgreSQL covers later retries.
            log.warn("Could not cache the idempotent response", e);
        }
    }

    private void release(String key, String claim) {
        try {
            store.release(key, claim);
        } catch (DataAccessException e) {
            // Do not mask the original error. The claim expires after lock-ttl.
            log.warn("Could not release the idempotency claim", e);
        }
    }

    private static void requireValid(String key) {
        if (key == null || key.isBlank()) {
            throw LedgerException.idempotencyKeyRequired();
        }
        if (!VALID_KEY.matcher(key).matches()) {
            throw LedgerException.invalidIdempotencyKey();
        }
    }
}
