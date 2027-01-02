package com.ledgercore.journal;

import jakarta.validation.constraints.Size;

public record ReverseEntryRequest(@Size(max = 500) String description) {
}
