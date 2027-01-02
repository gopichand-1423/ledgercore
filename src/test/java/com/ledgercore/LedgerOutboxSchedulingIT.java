package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.settlement.SettlementResponse;
import com.ledgercore.settlement.SettlementStatus;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Default configuration: the scheduled relay delivers without anyone calling it. */
class LedgerOutboxSchedulingIT extends ApiTestSupport {

    @Test
    void scheduledRelaySettlesAPostedEntry() {
        EntryResponse posted = post(entry(
                debit(account(AccountType.ASSET, false), 25),
                credit(account(AccountType.EQUITY, false), 25)));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(client.get()
                .uri(ENTRIES + "/{id}/settlement", posted.id())
                .exchange()
                .expectStatus().isOk()
                .expectBody(SettlementResponse.class)
                .returnResult().getResponseBody().status()).isEqualTo(SettlementStatus.SETTLED));
    }
}
