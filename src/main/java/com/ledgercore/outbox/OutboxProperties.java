package com.ledgercore.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** {@code maxAttempts} counts every publish attempt, including the first. */
@ConfigurationProperties("ledgercore.outbox")
public record OutboxProperties(
        @DefaultValue("ledger.events") String topic,
        @DefaultValue("100") int batchSize,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("1s") Duration initialBackoff,
        @DefaultValue("5m") Duration maxBackoff,
        @DefaultValue("10s") Duration sendTimeout) {

    public OutboxProperties {
        if (batchSize < 1 || maxAttempts < 1 || !initialBackoff.isPositive()
                || maxBackoff.compareTo(initialBackoff) < 0 || !sendTimeout.isPositive()) {
            throw new IllegalArgumentException("Invalid ledgercore.outbox settings");
        }
    }

    /** Doubles after each failure, capped at {@code maxBackoff}. */
    Duration backoffAfter(int attempts) {
        Duration backoff = initialBackoff.multipliedBy(1L << Math.min(attempts - 1, 20));
        return backoff.compareTo(maxBackoff) > 0 ? maxBackoff : backoff;
    }
}
