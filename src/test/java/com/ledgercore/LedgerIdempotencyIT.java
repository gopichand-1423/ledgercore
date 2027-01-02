package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.PostEntryRequest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

/** Real HTTP, real PostgreSQL, real Redis. Every test uses its own keys and accounts. */
class LedgerIdempotencyIT extends ApiTestSupport {

    private static final String REDIS_PREFIX = "ledgercore:idempotency:";
    private static final String REPLAYED = "Idempotency-Replayed";

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    DataSource dataSource;

    @Autowired
    JsonMapper json;

    private record Reply(int status, HttpHeaders headers, String body) {
    }

    private record Transfer(UUID from, UUID to, PostEntryRequest request) {
    }

    @Test
    void replayReturnsTheOriginalResponseAndPostsOnce() {
        Transfer t = transfer(100);
        String key = newKey();

        Reply first = send(key, t.request());
        Reply second = send(key, t.request());

        assertThat(first.status()).isEqualTo(201);
        assertThat(first.headers().getFirst(REPLAYED)).isNull();
        assertSameResponse(second, first);
        assertPostedOnce(t);
        assertThat(redis.getExpire(REDIS_PREFIX + key, TimeUnit.HOURS)).isBetween(23L, 24L);
    }

    @Test
    void lineOrderDoesNotChangeTheFingerprint() {
        Transfer t = transfer(100);
        String key = newKey();
        Reply first = send(key, t.request());

        Reply reordered = send(key, entry(credit(t.from(), 100), debit(t.to(), 100)));

        assertSameResponse(reordered, first);
        assertPostedOnce(t);
    }

    @Test
    void sameKeyWithADifferentPayloadIsRejected() {
        Transfer t = transfer(100);
        String key = newKey();
        assertThat(send(key, t.request()).status()).isEqualTo(201);

        Reply reused = send(key, entry(debit(t.to(), 99), credit(t.from(), 99)));

        assertProblem(reused, 422, "idempotency-key-reuse");
        assertPostedOnce(t);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   "})
    void blankKeyIsRejected(String key) {
        Transfer t = transfer(100);
        assertProblem(send(key, t.request()), 400, "idempotency-key-required");
        assertThat(balance(t.from())).isEqualTo(100);
    }

    @Test
    void missingOrOversizedKeyIsRejected() {
        Transfer t = transfer(100);

        assertProblem(send(null, t.request()), 400, "idempotency-key-required");
        assertProblem(send("k".repeat(256), t.request()), 400, "invalid-idempotency-key");
        assertProblem(reverse(null, UUID.randomUUID()), 400, "idempotency-key-required");
        assertThat(balance(t.from())).isEqualTo(100);
    }

    @Test
    void concurrentBurstWithOneKeyPostsExactlyOnce() throws Exception {
        Transfer t = transfer(100);
        String key = newKey();
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Reply> replies = new ArrayList<>();
        try {
            List<Future<Reply>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return send(key, t.request());
                }));
            }
            start.countDown();
            for (Future<Reply> future : futures) {
                replies.add(future.get(60, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(replies).extracting(Reply::status).containsOnly(201, 409).contains(201);
        assertThat(replies).filteredOn(r -> r.status() == 201).extracting(Reply::body).containsOnly(
                replies.stream().filter(r -> r.status() == 201).findFirst().orElseThrow().body());
        assertThat(replies).filteredOn(r -> r.status() == 201 && r.headers().getFirst(REPLAYED) == null)
                .hasSize(1);
        assertPostedOnce(t);
    }

    @Test
    void duplicateWhileTheFirstIsStillRunningIsAConflict() throws Exception {
        Transfer t = transfer(100);
        String key = newKey();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<Reply> first;
            // Holding the account lock keeps the first request inside its transaction.
            try (Connection blocker = lock(t.from())) {
                first = pool.submit(() -> send(key, t.request()));
                await().atMost(Duration.ofSeconds(10)).until(() -> redis.hasKey(REDIS_PREFIX + key));

                Reply duplicate = send(key, t.request());
                assertProblem(duplicate, 409, "idempotency-request-in-progress");
                assertThat(duplicate.headers().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
                assertProblem(send(key, entry(debit(t.to(), 1), credit(t.from(), 1))),
                        422, "idempotency-key-reuse");
                blocker.rollback();
            }
            assertThat(first.get(30, TimeUnit.SECONDS).status()).isEqualTo(201);
        } finally {
            pool.shutdownNow();
        }
        assertPostedOnce(t);
    }

    /** Simulates a lock TTL shorter than the transaction: PostgreSQL must still serialise. */
    @Test
    void expiredClaimWhileTheFirstIsStillRunningDoesNotPostTwice() throws Exception {
        Transfer t = transfer(100);
        String key = newKey();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Reply> first;
            Future<Reply> second;
            try (Connection blocker = lock(t.from())) {
                first = pool.submit(() -> send(key, t.request()));
                await().atMost(Duration.ofSeconds(10)).until(() -> redis.hasKey(REDIS_PREFIX + key));
                redis.delete(REDIS_PREFIX + key);
                second = pool.submit(() -> send(key, t.request()));
                await().atMost(Duration.ofSeconds(10)).until(() -> sql(
                        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
                        .query(Long.class).single() == 1);
                blocker.rollback();
            }
            Reply winner = first.get(30, TimeUnit.SECONDS);
            assertThat(winner.status()).isEqualTo(201);
            assertSameResponse(second.get(30, TimeUnit.SECONDS), winner);
        } finally {
            pool.shutdownNow();
        }
        assertPostedOnce(t);
    }

    /** Covers a crash after commit, eviction, a Redis restart and the 24h expiry. */
    @Test
    void lostRedisRecordIsRebuiltFromPostgres() {
        Transfer t = transfer(100);
        String key = newKey();
        Reply first = send(key, t.request());

        redis.delete(REDIS_PREFIX + key);
        assertProblem(send(key, entry(debit(t.to(), 1), credit(t.from(), 1))), 422, "idempotency-key-reuse");
        assertThat(redis.hasKey(REDIS_PREFIX + key)).isFalse();

        assertSameResponse(send(key, t.request()), first);
        assertPostedOnce(t);
    }

    @Test
    void failedRequestReleasesTheKeyForARetry() {
        UUID from = fundedAsset(10);
        UUID to = account(AccountType.ASSET, false);
        PostEntryRequest request = entry(debit(to, 100), credit(from, 100));
        String key = newKey();

        assertProblem(send(key, request), 422, "insufficient-funds");
        assertThat(redis.hasKey(REDIS_PREFIX + key)).isFalse();

        UUID equity = account(AccountType.EQUITY, false);
        post(entry(debit(from, 90), credit(equity, 90)));

        assertThat(send(key, request).status()).isEqualTo(201);
        assertThat(balance(from)).isZero();
        assertThat(balance(to)).isEqualTo(100);
    }

    @Test
    void reversalReplayReturnsTheSameReversingEntry() {
        Transfer t = transfer(100);
        EntryResponse original = post(t.request());
        String key = newKey();

        Reply first = reverse(key, original.id());
        Reply second = reverse(key, original.id());

        assertThat(first.status()).isEqualTo(201);
        assertSameResponse(second, first);
        assertThat(json.readValue(first.body(), EntryResponse.class).reversesEntryId()).isEqualTo(original.id());
        assertThat(balance(t.from())).isEqualTo(100);
        assertThat(balance(t.to())).isZero();
        assertThat(sql("SELECT count(*) FROM journal_entries WHERE reverses_entry_id = ?")
                .param(original.id()).query(Long.class).single()).isEqualTo(1);
        // The same key aimed at another entry is a different request.
        assertProblem(reverse(key, UUID.randomUUID()), 422, "idempotency-key-reuse");
    }

    @Test
    void databaseKeepsIdempotencyRecordsUniqueAndAppendOnly() {
        Transfer t = transfer(100);
        String key = newKey();
        send(key, t.request());
        String insert = "INSERT INTO idempotency_keys (idempotency_key, request_fingerprint, journal_entry_id) "
                + "VALUES (?, ?, ?)";
        String hash = "0".repeat(64);

        assertSqlState("23505", () -> sql(insert).params(List.of(key, hash, UUID.randomUUID())).update());
        assertSqlState("23503", () -> sql(insert).params(List.of(newKey(), hash, UUID.randomUUID())).update());
        assertSqlState("23514", () -> sql(insert).params(List.of(newKey(), "bad", UUID.randomUUID())).update());
        assertSqlState("LC003", () -> sql("UPDATE idempotency_keys SET request_fingerprint = ?")
                .param(hash).update());
        assertSqlState("LC003", () -> sql("DELETE FROM idempotency_keys").update());
        assertSqlState("LC003", () -> sql("TRUNCATE idempotency_keys").update());
    }

    // ---- helpers ---------------------------------------------------------

    private Transfer transfer(long amount) {
        UUID from = fundedAsset(amount);
        UUID to = account(AccountType.ASSET, false);
        return new Transfer(from, to, entry(debit(to, amount), credit(from, amount)));
    }

    private Reply send(String key, PostEntryRequest request) {
        var spec = client.post().uri(ENTRIES);
        if (key != null) {
            spec.header(KEY_HEADER, key);
        }
        var result = spec.contentType(MediaType.APPLICATION_JSON).body(request)
                .exchange().expectBody().returnResult();
        return new Reply(result.getStatus().value(), result.getResponseHeaders(),
                new String(result.getResponseBody(), java.nio.charset.StandardCharsets.UTF_8));
    }

    private Reply reverse(String key, UUID entryId) {
        var spec = client.post().uri(ENTRIES + "/{id}/reverse", entryId);
        if (key != null) {
            spec.header(KEY_HEADER, key);
        }
        var result = spec.exchange().expectBody().returnResult();
        return new Reply(result.getStatus().value(), result.getResponseHeaders(),
                new String(result.getResponseBody(), java.nio.charset.StandardCharsets.UTF_8));
    }

    private void assertSameResponse(Reply replay, Reply original) {
        assertThat(replay.status()).isEqualTo(original.status());
        assertThat(replay.body()).isEqualTo(original.body());
        assertThat(replay.headers().getLocation()).isEqualTo(original.headers().getLocation());
        assertThat(replay.headers().getFirst(REPLAYED)).isEqualTo("true");
    }

    private void assertProblem(Reply reply, int status, String code) {
        assertThat(reply.status()).isEqualTo(status);
        assertThat(json.readTree(reply.body()).get("type").asString())
                .isEqualTo("urn:ledgercore:problem:" + code);
    }

    /** One transfer line on the destination, and both balances moved once. */
    private void assertPostedOnce(Transfer t) {
        assertThat(sql("SELECT count(*) FROM ledger_lines WHERE account_id = ?")
                .param(t.to()).query(Long.class).single()).isEqualTo(1);
        assertThat(balance(t.from())).isZero();
        assertThat(balance(t.to())).isEqualTo(100);
    }

    private JdbcClient.StatementSpec sql(String statement) {
        return JdbcClient.create(dataSource).sql(statement);
    }

    private Connection lock(UUID account) throws SQLException {
        Connection connection = dataSource.getConnection();
        connection.setAutoCommit(false);
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM accounts WHERE id = ? FOR UPDATE")) {
            statement.setObject(1, account);
            statement.execute();
        }
        return connection;
    }

    private static void assertSqlState(String state, Runnable statement) {
        assertThatThrownBy(statement::run)
                .rootCause()
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(state));
    }
}
