package com.ledgercore;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/** The scheduled job records runs without anyone calling the API. */
@TestPropertySource(properties = "ledgercore.reconciliation.scheduling.interval=1s")
class LedgerReconciliationSchedulingIT extends ApiTestSupport {

    @Test
    void scheduledReconciliationRecordsARun() {
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> client.get()
                .uri("/api/v1/reconciliation/runs/latest")
                .exchange()
                .expectStatus().isOk());
    }
}
