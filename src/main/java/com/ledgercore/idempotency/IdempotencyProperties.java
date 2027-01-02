package com.ledgercore.idempotency;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("ledgercore.idempotency")
public record IdempotencyProperties(
        @DefaultValue("30s") Duration lockTtl,
        @DefaultValue("24h") Duration completedTtl) {

    public IdempotencyProperties {
        if (!lockTtl.isPositive() || !completedTtl.isPositive()) {
            throw new IllegalArgumentException("Idempotency TTLs must be positive");
        }
    }
}
