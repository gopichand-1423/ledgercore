package com.ledgercore.journal;

import com.ledgercore.idempotency.Fingerprint;
import java.util.Comparator;
import java.util.UUID;

/** What makes two write requests "the same request". */
final class JournalFingerprints {

    /** Lines are a set: sending them in another order is still the same entry. */
    private static final Comparator<LineDto> CANONICAL_ORDER = Comparator
            .comparing((LineDto line) -> line.accountId().toString())
            .thenComparing(LineDto::direction)
            .thenComparing(LineDto::amount);

    private JournalFingerprints() {
    }

    static String post(PostEntryRequest request) {
        Fingerprint fingerprint = new Fingerprint()
                .add("POST /api/v1/journal-entries")
                .add(request.currency())
                .add(request.description());
        request.lines().stream().sorted(CANONICAL_ORDER).forEach(line -> fingerprint
                .add(line.accountId())
                .add(line.direction())
                .add(line.amount()));
        return fingerprint.sha256();
    }

    /** No body, no description and a blank description all post the same reversal. */
    static String reverse(UUID originalId, String description) {
        return new Fingerprint()
                .add("POST /api/v1/journal-entries/{id}/reverse")
                .add(originalId)
                .add(description == null || description.isBlank() ? null : description)
                .sha256();
    }
}
