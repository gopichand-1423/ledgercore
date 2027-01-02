package com.ledgercore.journal;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.util.UUID;

/** One ledger line, in requests and responses. {@code amount} is in minor units. */
public record LineDto(@NotNull UUID accountId, @NotNull Direction direction, @NotNull @Positive Long amount) {
}
