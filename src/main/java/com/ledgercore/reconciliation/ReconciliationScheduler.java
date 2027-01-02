package com.ledgercore.reconciliation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/** Set {@code ledgercore.reconciliation.scheduling.enabled=false} to turn it off. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "ledgercore.reconciliation.scheduling.enabled", havingValue = "true",
        matchIfMissing = true)
class ReconciliationScheduler {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationScheduler.class);

    private final ReconciliationService reconciliation;

    ReconciliationScheduler(ReconciliationService reconciliation) {
        this.reconciliation = reconciliation;
    }

    // The initial delay keeps a run from competing with application startup.
    @Scheduled(initialDelayString = "${ledgercore.reconciliation.scheduling.interval:5m}",
            fixedDelayString = "${ledgercore.reconciliation.scheduling.interval:5m}")
    void reconcile() {
        ReconciliationReport report = reconciliation.run();
        if (report.status() == RunStatus.DRIFT_DETECTED) {
            log.error("Reconciliation run {} found drift: {}", report.id(), report.summary());
        }
    }
}
