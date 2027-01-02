package com.ledgercore.reconciliation;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** {@code settlementGrace} is how long a published event may wait for its settlement. */
@ConfigurationProperties("ledgercore.reconciliation")
public record ReconciliationProperties(@DefaultValue("5m") Duration settlementGrace) {

    public ReconciliationProperties {
        if (settlementGrace.isNegative()) {
            throw new IllegalArgumentException("ledgercore.reconciliation.settlement-grace must not be negative");
        }
    }
}
