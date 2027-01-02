package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.PostEntryRequest;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;

class LedgerPostingIT extends ApiTestSupport {

    @Autowired
    DataSource dataSource;

    @Test
    void createsAccountWithZeroBalanceAndDefaults() {
        client.post().uri(ACCOUNTS)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"name\":\"Cash\",\"type\":\"ASSET\",\"currency\":\"INR\"}")
                .exchange()
                .expectStatus().isCreated()
                .expectHeader().exists("Location")
                .expectBody()
                .jsonPath("$.balance").isEqualTo(0)
                .jsonPath("$.allowNegative").isEqualTo(false);
    }

    @Test
    void duplicateAccountCodeIsAConflict() {
        String body = "{\"code\":\"" + UUID.randomUUID() + "\",\"name\":\"x\",\"type\":\"ASSET\",\"currency\":\"INR\"}";
        client.post().uri(ACCOUNTS).contentType(MediaType.APPLICATION_JSON).body(body)
                .exchange().expectStatus().isCreated();
        client.post().uri(ACCOUNTS).contentType(MediaType.APPLICATION_JSON).body(body)
                .exchange().expectStatus().isEqualTo(409);
    }

    @Test
    void postsTwoLineAndMultiLineEntriesAndTracksBalances() {
        UUID cash = fundedAsset(10_000);
        UUID wallet = account(AccountType.LIABILITY, false);
        UUID fees = account(AccountType.REVENUE, false);

        EntryResponse posted = post(entry(debit(cash, 1_000), credit(wallet, 975), credit(fees, 25)));

        assertThat(balance(cash)).isEqualTo(11_000);
        assertThat(balance(wallet)).isEqualTo(975);
        assertThat(balance(fees)).isEqualTo(25);
        client.get().uri(ENTRIES + "/{id}", posted.id())
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.lines.length()").isEqualTo(3);
    }

    @Test
    void reversalRestoresBalancesAndCannotBeRepeated() {
        UUID from = fundedAsset(500);
        UUID to = account(AccountType.ASSET, false);
        EntryResponse original = post(entry(debit(to, 200), credit(from, 200)));

        EntryResponse reversal = client.post().uri(ENTRIES + "/{id}/reverse", original.id()).header(KEY_HEADER, newKey())
                .exchange()
                .expectStatus().isCreated()
                .expectBody(EntryResponse.class)
                .returnResult().getResponseBody();

        assertThat(reversal.reversesEntryId()).isEqualTo(original.id());
        assertThat(reversal.lines()).containsExactlyInAnyOrder(credit(to, 200), debit(from, 200));
        assertThat(balance(from)).isEqualTo(500);
        assertThat(balance(to)).isZero();

        // Must report the duplicate, not the now-empty destination account.
        client.post().uri(ENTRIES + "/{id}/reverse", original.id()).header(KEY_HEADER, newKey())
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectBody()
                .jsonPath("$.type").isEqualTo("urn:ledgercore:problem:duplicate-reversal");
    }

    @Test
    void reversalCannotOverdrawAnAccountThatHasSpentTheMoney() {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);
        UUID elsewhere = account(AccountType.ASSET, false);
        EntryResponse original = post(entry(debit(to, 100), credit(from, 100)));
        post(entry(debit(elsewhere, 100), credit(to, 100)));

        client.post().uri(ENTRIES + "/{id}/reverse", original.id()).header(KEY_HEADER, newKey())
                .exchange()
                .expectStatus().isEqualTo(422);
        assertThat(balance(from)).isZero();
    }

    @Test
    void rejectsInsufficientFundsWithoutPartialWrites() {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);

        expectRule(entry(debit(to, 101), credit(from, 101)), "insufficient-funds");

        assertThat(balance(from)).isEqualTo(100);
        assertThat(balance(to)).isZero();
    }

    @Test
    void allowsNegativeBalanceOnlyWhenEnabled() {
        UUID clearing = account(AccountType.ASSET, true);
        UUID to = account(AccountType.ASSET, false);

        post(entry(debit(to, 300), credit(clearing, 300)));

        assertThat(balance(clearing)).isEqualTo(-300);
        assertThat(balance(to)).isEqualTo(300);
    }

    @Test
    void rejectsUnbalancedEntry() {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);
        expectRule(entry(debit(to, 10), credit(from, 9)), "unbalanced-entry");
    }

    @Test
    void rejectsCurrencyMismatch() {
        UUID inr = fundedAsset(100);
        UUID usd = account(AccountType.ASSET, "USD", false);
        expectRule(entry(debit(usd, 10), credit(inr, 10)), "currency-mismatch");
        assertThat(balance(inr)).isEqualTo(100);
    }

    @Test
    void missingResourcesAreNotFound() {
        UUID from = fundedAsset(100);
        client.get().uri(ACCOUNTS + "/{id}", UUID.randomUUID()).exchange().expectStatus().isNotFound();
        client.get().uri(ENTRIES + "/{id}", UUID.randomUUID()).exchange().expectStatus().isNotFound();
        client.post().uri(ENTRIES + "/{id}/reverse", UUID.randomUUID()).header(KEY_HEADER, newKey()).exchange().expectStatus().isNotFound();
        assertThat(postStatus(entry(debit(UUID.randomUUID(), 1), credit(from, 1)))).isEqualTo(404);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "not json",
        "{}",
        "{\"currency\":\"INR\",\"description\":\"x\",\"lines\":[]}",
        "{\"currency\":\"inr\",\"description\":\"x\",\"lines\":[%1$s,%2$s]}",
        "{\"currency\":\"INR\",\"description\":\"x\",\"lines\":[%1$s,null]}",
        "{\"currency\":\"INR\",\"description\":\"x\",\"extra\":1,\"lines\":[%1$s,%2$s]}"
    })
    void malformedEntriesAreBadRequests(String template) {
        UUID id = UUID.randomUUID();
        String debit = "{\"accountId\":\"" + id + "\",\"direction\":\"DEBIT\",\"amount\":1}";
        String credit = "{\"accountId\":\"" + id + "\",\"direction\":\"CREDIT\",\"amount\":1}";
        expectBadRequest(template.formatted(debit, credit));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "\"direction\":\"DEBIT\",\"amount\":10.5",
        "\"direction\":\"DEBIT\",\"amount\":0",
        "\"direction\":\"DEBIT\",\"amount\":-5",
        "\"direction\":\"DEBIT\",\"amount\":9223372036854775808",
        "\"direction\":0,\"amount\":1"
    })
    void badAmountsAndDirectionsAreBadRequests(String fields) {
        String line = "{\"accountId\":\"" + UUID.randomUUID() + "\"," + fields + "}";
        expectBadRequest("{\"currency\":\"INR\",\"description\":\"x\",\"lines\":[" + line + "," + line + "]}");
    }

    @Test
    void unknownIsoCurrencyIsABadRequest() {
        client.post().uri(ACCOUNTS)
                .contentType(MediaType.APPLICATION_JSON)
                .body("{\"name\":\"x\",\"type\":\"ASSET\",\"currency\":\"ZZZ\"}")
                .exchange()
                .expectStatus().isBadRequest();
    }

    // ---- database backstops added by V2 ---------------------------------

    @Test
    void databaseRejectsADirectBalanceEdit() {
        UUID asset = fundedAsset(100);
        assertThatThrownBy(() -> JdbcClient.create(dataSource)
                .sql("UPDATE accounts SET balance = 1000000 WHERE id = ?").param(asset).update())
                .rootCause()
                .isInstanceOfSatisfying(SQLException.class,
                        e -> assertThat(e.getSQLState()).isEqualTo("LC003"));
        assertThat(balance(asset)).isEqualTo(100);
    }

    @Test
    void databaseRejectsAnOverdraftThatBypassesTheService() {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);
        // One statement under autocommit: entry and both lines commit together.
        assertThatThrownBy(() -> JdbcClient.create(dataSource)
                .sql("""
                        WITH e AS (
                            INSERT INTO journal_entries (currency, description)
                            VALUES ('INR', 'bypass') RETURNING id)
                        INSERT INTO ledger_lines (journal_entry_id, account_id, currency, direction, amount)
                        SELECT e.id, v.account_id, 'INR', v.direction, 101
                          FROM e, (VALUES (?::uuid, 'DEBIT'), (?::uuid, 'CREDIT')) AS v(account_id, direction)
                        """)
                .params(List.of(to, from))
                .update())
                .rootCause()
                .isInstanceOfSatisfying(SQLException.class,
                        e -> assertThat(e.getSQLState()).isEqualTo("LC005"));
        assertThat(balance(from)).isEqualTo(100);
    }

    private void expectRule(PostEntryRequest request, String code) {
        client.post().uri(ENTRIES)
                .header(KEY_HEADER, newKey())
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .exchange()
                .expectStatus().isEqualTo(422)
                .expectHeader().contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .expectBody()
                .jsonPath("$.type").isEqualTo("urn:ledgercore:problem:" + code);
    }

    private void expectBadRequest(String body) {
        client.post().uri(ENTRIES)
                .header(KEY_HEADER, newKey())
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .exchange()
                .expectStatus().isBadRequest()
                .expectHeader().contentType(MediaType.APPLICATION_PROBLEM_JSON);
    }
}
