package com.ledgercore;

import com.ledgercore.account.AccountResponse;
import com.ledgercore.account.AccountType;
import com.ledgercore.account.CreateAccountRequest;
import com.ledgercore.journal.Direction;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.LineDto;
import com.ledgercore.journal.PostEntryRequest;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureRestTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.client.RestTestClient;

/** Real HTTP against a random port and a real PostgreSQL. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureRestTestClient
@Import(TestcontainersConfiguration.class)
abstract class ApiTestSupport {

    static final String ACCOUNTS = "/api/v1/accounts";
    static final String ENTRIES = "/api/v1/journal-entries";
    static final String KEY_HEADER = "Idempotency-Key";

    @Autowired
    RestTestClient client;

    UUID account(AccountType type, boolean allowNegative) {
        return account(type, "INR", allowNegative);
    }

    UUID account(AccountType type, String currency, boolean allowNegative) {
        return client.post().uri(ACCOUNTS)
                .contentType(MediaType.APPLICATION_JSON)
                .body(new CreateAccountRequest(null, "test account", type, currency, allowNegative))
                .exchange()
                .expectStatus().isCreated()
                .expectBody(AccountResponse.class)
                .returnResult().getResponseBody().id();
    }

    /** An ASSET account that cannot go negative, funded against a fresh equity account. */
    UUID fundedAsset(long amount) {
        UUID asset = account(AccountType.ASSET, false);
        UUID equity = account(AccountType.EQUITY, false);
        post(entry(debit(asset, amount), credit(equity, amount)));
        return asset;
    }

    long balance(UUID account) {
        return client.get().uri(ACCOUNTS + "/{id}", account)
                .exchange()
                .expectStatus().isOk()
                .expectBody(AccountResponse.class)
                .returnResult().getResponseBody().balance();
    }

    EntryResponse post(PostEntryRequest request) {
        return client.post().uri(ENTRIES)
                .header(KEY_HEADER, newKey())
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(EntryResponse.class)
                .returnResult().getResponseBody();
    }

    int postStatus(PostEntryRequest request) {
        return client.post().uri(ENTRIES)
                .header(KEY_HEADER, newKey())
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .exchange()
                .returnResult().getStatus().value();
    }

    static String newKey() {
        return UUID.randomUUID().toString();
    }

    static PostEntryRequest entry(LineDto... lines) {
        return new PostEntryRequest("INR", "test entry", List.of(lines));
    }

    static LineDto debit(UUID account, long amount) {
        return new LineDto(account, Direction.DEBIT, amount);
    }

    static LineDto credit(UUID account, long amount) {
        return new LineDto(account, Direction.CREDIT, amount);
    }
}
