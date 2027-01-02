package com.ledgercore.account;

import java.time.Instant;
import java.util.UUID;

/** {@code balance} is in minor units, on the account's normal side. */
public record AccountResponse(UUID id, String code, String name, AccountType type, String currency,
        boolean allowNegative, long balance, Instant createdAt) {
}
