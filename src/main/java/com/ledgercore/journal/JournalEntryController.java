package com.ledgercore.journal;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/journal-entries")
class JournalEntryController {

    private final PostingService posting;

    JournalEntryController(PostingService posting) {
        this.posting = posting;
    }

    @PostMapping
    ResponseEntity<EntryResponse> post(@Valid @RequestBody PostEntryRequest request) {
        return created(posting.post(request));
    }

    @GetMapping("/{id}")
    EntryResponse get(@PathVariable UUID id) {
        return posting.get(id);
    }

    @PostMapping("/{id}/reverse")
    ResponseEntity<EntryResponse> reverse(@PathVariable UUID id,
            @Valid @RequestBody(required = false) ReverseEntryRequest request) {
        return created(posting.reverse(id, request == null ? null : request.description()));
    }

    private static ResponseEntity<EntryResponse> created(EntryResponse entry) {
        return ResponseEntity.created(URI.create("/api/v1/journal-entries/" + entry.id())).body(entry);
    }
}
