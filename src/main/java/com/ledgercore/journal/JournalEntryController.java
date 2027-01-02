package com.ledgercore.journal;

import com.ledgercore.idempotency.IdempotentRequests;
import com.ledgercore.idempotency.StoredResponse;
import jakarta.validation.Valid;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/journal-entries")
class JournalEntryController {

    private static final String KEY_HEADER = "Idempotency-Key";
    private static final String REPLAYED_HEADER = "Idempotency-Replayed";

    private final PostingService posting;
    private final IdempotentPosting idempotentPosting;
    private final IdempotentRequests requests;

    JournalEntryController(PostingService posting, IdempotentPosting idempotentPosting,
            IdempotentRequests requests) {
        this.posting = posting;
        this.idempotentPosting = idempotentPosting;
        this.requests = requests;
    }

    // The header is "optional" here so that a missing one gets our own problem type.
    @PostMapping
    ResponseEntity<byte[]> post(@RequestHeader(name = KEY_HEADER, required = false) String key,
            @Valid @RequestBody PostEntryRequest request) {
        String fingerprint = JournalFingerprints.post(request);
        return respond(requests.execute(key, fingerprint,
                () -> idempotentPosting.execute(key, fingerprint, () -> posting.post(request))));
    }

    @GetMapping("/{id}")
    EntryResponse get(@PathVariable UUID id) {
        return posting.get(id);
    }

    @PostMapping("/{id}/reverse")
    ResponseEntity<byte[]> reverse(@RequestHeader(name = KEY_HEADER, required = false) String key,
            @PathVariable UUID id,
            @Valid @RequestBody(required = false) ReverseEntryRequest request) {
        String description = request == null ? null : request.description();
        String fingerprint = JournalFingerprints.reverse(id, description);
        return respond(requests.execute(key, fingerprint,
                () -> idempotentPosting.execute(key, fingerprint, () -> posting.reverse(id, description))));
    }

    /** Bytes, not an object, so a replay is identical to the original response. */
    private static ResponseEntity<byte[]> respond(StoredResponse response) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(response.status())
                .location(URI.create(response.location()))
                .contentType(MediaType.APPLICATION_JSON);
        if (response.replayed()) {
            builder.header(REPLAYED_HEADER, "true");
        }
        return builder.body(response.body().getBytes(StandardCharsets.UTF_8));
    }
}
