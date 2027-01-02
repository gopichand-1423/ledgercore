package com.ledgercore.idempotency;

/** A successful response, kept verbatim. {@code replayed} is true when nothing new was posted. */
public record StoredResponse(int status, String location, String body, boolean replayed) {

    StoredResponse asReplay() {
        return new StoredResponse(status, location, body, true);
    }
}
