package com.ledgercore.journal;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record EntryResponse(UUID id, String currency, String description, UUID reversesEntryId,
        Instant createdAt, List<LineDto> lines) {
}
