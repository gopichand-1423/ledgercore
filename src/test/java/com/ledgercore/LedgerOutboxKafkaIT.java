package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.ledgercore.account.AccountType;
import com.ledgercore.journal.EntryResponse;
import com.ledgercore.journal.PostEntryRequest;
import com.ledgercore.journal.PostingService;
import com.ledgercore.outbox.LedgerEvent;
import com.ledgercore.outbox.OutboxPublisher;
import com.ledgercore.outbox.OutboxPublisher.BatchResult;
import com.ledgercore.settlement.SettlementResponse;
import com.ledgercore.settlement.SettlementStatus;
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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Real PostgreSQL, Redis and Kafka. The scheduler is off so each test decides
 * when the relay runs; the small batch lets concurrent relays interleave.
 */
@TestPropertySource(properties = {
    "ledgercore.outbox.scheduling-enabled=false",
    "ledgercore.outbox.batch-size=5",
    "ledgercore.outbox.max-attempts=3",
    "ledgercore.outbox.initial-backoff=1m"
})
class LedgerOutboxKafkaIT extends ApiTestSupport {

    private static final String TOPIC = "ledger.events";
    private static final String DEAD_LETTERS = TOPIC + ".DLT";
    private static final String GROUP = "ledgercore-settlement";
    private static final Duration PATIENCE = Duration.ofSeconds(60);

    @Autowired
    OutboxPublisher publisher;

    @Autowired
    PostingService posting;

    @Autowired
    PlatformTransactionManager transactionManager;

    @Autowired
    DataSource dataSource;

    @Autowired
    JsonMapper json;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    ConsumerFactory<String, String> consumers;

    @Autowired
    KafkaAdmin kafkaAdmin;

    private record Outbox(String eventType, String status, int attempts, boolean published, String payload) {
    }

    @BeforeEach
    void emptyTheOutbox() {
        drain();
    }

    // ---- happy path ------------------------------------------------------

    @Test
    void postingAndReversalTravelThroughKafkaToSettlement() {
        PostEntryRequest request = transfer();
        drain();

        EntryResponse posted = post(request);
        assertPendingThenDeliver(posted, LedgerEvent.POSTED);

        EntryResponse reversal = client.post().uri(ENTRIES + "/{id}/reverse", posted.id())
                .header(KEY_HEADER, newKey())
                .exchange()
                .expectStatus().isCreated()
                .expectBody(EntryResponse.class)
                .returnResult().getResponseBody();
        assertPendingThenDeliver(reversal, LedgerEvent.REVERSED);

        assertThat(json.readValue(outbox(reversal.id()).payload(), LedgerEvent.class).reversesEntryId())
                .isEqualTo(posted.id());
        // Keyed by the entry id, once each.
        assertThat(readAll(TOPIC))
                .filteredOn(r -> r.key().equals(posted.id().toString()))
                .hasSize(1);
        assertThat(readAll(TOPIC))
                .filteredOn(r -> r.key().equals(reversal.id().toString()))
                .hasSize(1);
    }

    @Test
    void idempotentReplayDoesNotWriteASecondEvent() {
        PostEntryRequest request = transfer();
        String key = newKey();
        long before = outboxCount();

        for (int i = 0; i < 2; i++) {
            client.post().uri(ENTRIES).header(KEY_HEADER, key)
                    .contentType(MediaType.APPLICATION_JSON).body(request)
                    .exchange()
                    .expectStatus().isCreated();
        }

        assertThat(outboxCount()).isEqualTo(before + 1);
    }

    @Test
    void settlementOfAnUnknownEntryIsNotFound() {
        client.get().uri(ENTRIES + "/{id}/settlement", UUID.randomUUID())
                .exchange()
                .expectStatus().isNotFound();
    }

    // ---- atomicity -------------------------------------------------------

    @Test
    void rejectedPostingWritesNoEvent() {
        UUID from = fundedAsset(10);
        UUID to = account(AccountType.ASSET, false);
        long before = outboxCount();

        assertThat(postStatus(entry(debit(to, 100), credit(from, 100)))).isEqualTo(422);

        assertThat(outboxCount()).isEqualTo(before);
    }

    /** The stronger proof: the event row was already written when the transaction failed. */
    @Test
    void rollbackAfterTheEventWasWrittenDiscardsItWithTheEntry() {
        PostEntryRequest request = transfer();
        long before = outboxCount();
        UUID[] written = new UUID[1];

        assertThatThrownBy(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            written[0] = posting.post(request).id();
            assertThat(outboxCount()).isEqualTo(before + 1);
            throw new IllegalStateException("fail before commit");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(outboxCount()).isEqualTo(before);
        assertThat(sql("SELECT count(*) FROM journal_entries WHERE id = ?")
                .param(written[0]).query(Long.class).single()).isZero();
    }

    // ---- concurrent relays -----------------------------------------------

    @Test
    void relaySkipsRowsLockedByAnotherRelay() throws Exception {
        List<UUID> entries = pendingEntries(3);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (PreparedStatement lock = other.prepareStatement(
                    "SELECT 1 FROM outbox_events WHERE aggregate_id = ? FOR UPDATE")) {
                lock.setObject(1, entries.getFirst());
                lock.execute();
            }

            // Would time out here if the relay waited for the lock.
            BatchResult result = pool.submit(publisher::publishBatch).get(30, TimeUnit.SECONDS);

            assertThat(result).isEqualTo(new BatchResult(2, 0));
            assertThat(outbox(entries.getFirst()).status()).isEqualTo("PENDING");
            other.rollback();
        } finally {
            pool.shutdownNow();
        }
        assertThat(publisher.publishBatch()).isEqualTo(new BatchResult(1, 0));
    }

    @Test
    void concurrentRelaysPublishEveryEventExactlyOnce() throws Exception {
        List<UUID> entries = pendingEntries(40);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        int published = 0;
        try {
            List<Future<Integer>> workers = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                workers.add(pool.submit(() -> {
                    start.await();
                    return drain();
                }));
            }
            start.countDown();
            for (Future<Integer> worker : workers) {
                published += worker.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(published).isEqualTo(entries.size());
        assertThat(entries).allSatisfy(id -> assertThat(outbox(id).status()).isEqualTo("PUBLISHED"));
        List<String> keys = readAll(TOPIC).stream().map(ConsumerRecord::key).toList();
        assertThat(entries).allSatisfy(id -> assertThat(keys).containsOnlyOnce(id.toString()));
        await().atMost(PATIENCE).untilAsserted(() -> assertThat(entries)
                .allSatisfy(id -> assertThat(settlement(id).status()).isEqualTo(SettlementStatus.SETTLED)));
    }

    // ---- publish failure -------------------------------------------------

    /** A record over the producer's 1 MB limit is a real failure, no mocks needed. */
    @Test
    void failingEventBacksOffAndIsThenMarkedFailed() {
        UUID aggregate = UUID.randomUUID();
        sql("""
                INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
                VALUES ('JOURNAL_ENTRY', ?, 'JOURNAL_ENTRY_POSTED', CAST(? AS JSONB))
                """)
                .param(aggregate)
                .param("{\"padding\":\"" + "x".repeat(2_000_000) + "\"}")
                .update();

        for (int attempt = 1; attempt <= 3; attempt++) {
            assertThat(publisher.publishBatch()).isEqualTo(new BatchResult(0, 1));
            Outbox row = outbox(aggregate);
            assertThat(row.attempts()).isEqualTo(attempt);
            assertThat(row.status()).isEqualTo(attempt < 3 ? "PENDING" : "FAILED");
            assertThat(row.published()).isFalse();
            // Not due again until the backoff has passed.
            assertThat(publisher.publishBatch()).isEqualTo(new BatchResult(0, 0));
            sql("UPDATE outbox_events SET next_attempt_at = now() WHERE aggregate_id = ?")
                    .param(aggregate).update();
        }
        assertThat(publisher.publishBatch()).isEqualTo(new BatchResult(0, 0));
    }

    // ---- consumer --------------------------------------------------------

    @Test
    void redeliveredEventIsIgnored() throws Exception {
        EntryResponse posted = post(transfer());
        drain();
        SettlementResponse first = awaitSettled(posted.id());

        RecordMetadata duplicate = kafka.send(TOPIC, posted.id().toString(), outbox(posted.id()).payload())
                .get(10, TimeUnit.SECONDS).getRecordMetadata();
        awaitConsumed(duplicate);

        assertThat(sql("SELECT count(*) FROM settlement_records WHERE journal_entry_id = ?")
                .param(posted.id()).query(Long.class).single()).isEqualTo(1);
        assertThat(settlement(posted.id())).isEqualTo(first);
        // An error would have ended in the dead-letter topic before the offset moved.
        assertThat(readAll(DEAD_LETTERS)).noneMatch(r -> posted.id().toString().equals(r.key()));
    }

    @Test
    void unreadableMessageIsDeadLetteredAndConsumptionContinues() throws Exception {
        String key = UUID.randomUUID().toString();

        RecordMetadata poison = kafka.send(TOPIC, key, "not json")
                .get(10, TimeUnit.SECONDS).getRecordMetadata();
        awaitConsumed(poison);

        assertThat(readAll(DEAD_LETTERS)).filteredOn(r -> key.equals(r.key()))
                .extracting(ConsumerRecord::value).containsExactly("not json");
        EntryResponse posted = post(transfer());
        drain();
        awaitSettled(posted.id());
    }

    // ---- database invariants ---------------------------------------------

    @Test
    void databaseProtectsSettlementAndOutboxRows() {
        EntryResponse posted = post(transfer());
        drain();
        SettlementResponse settled = awaitSettled(posted.id());
        String insert = "INSERT INTO settlement_records (event_id, journal_entry_id, event_type) VALUES (?, ?, 'X')";

        assertSqlState("23505", () -> sql(insert).params(List.of(settled.eventId(), UUID.randomUUID())).update());
        assertSqlState("23505", () -> sql(insert).params(List.of(UUID.randomUUID(), posted.id())).update());
        assertSqlState("LC003", () -> sql("UPDATE settlement_records SET event_type = 'X'").update());
        assertSqlState("LC003", () -> sql("DELETE FROM settlement_records").update());
        assertSqlState("LC003", () -> sql("TRUNCATE settlement_records").update());
        assertSqlState("23514", () -> sql("UPDATE outbox_events SET published_at = NULL WHERE aggregate_id = ?")
                .param(posted.id()).update());
    }

    // ---- helpers ---------------------------------------------------------

    private PostEntryRequest transfer() {
        UUID from = fundedAsset(100);
        UUID to = account(AccountType.ASSET, false);
        return entry(debit(to, 100), credit(from, 100));
    }

    /** Entries whose events are the only ones waiting. */
    private List<UUID> pendingEntries(int count) {
        UUID asset = account(AccountType.ASSET, false);
        UUID equity = account(AccountType.EQUITY, false);
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ids.add(post(entry(debit(asset, 1), credit(equity, 1))).id());
        }
        return ids;
    }

    private int drain() {
        int total = 0;
        BatchResult result;
        do {
            result = publisher.publishBatch();
            assertThat(result.failed()).isZero();
            total += result.published();
        } while (result.published() > 0);
        return total;
    }

    private void assertPendingThenDeliver(EntryResponse entry, String eventType) {
        Outbox before = outbox(entry.id());
        assertThat(before.eventType()).isEqualTo(eventType);
        assertThat(before.status()).isEqualTo("PENDING");
        assertThat(before.published()).isFalse();
        assertThat(settlement(entry.id()).status()).isEqualTo(SettlementStatus.PENDING);

        assertThat(publisher.publishBatch()).isEqualTo(new BatchResult(1, 0));

        awaitSettled(entry.id());
        Outbox after = outbox(entry.id());
        assertThat(after.status()).isEqualTo("PUBLISHED");
        assertThat(after.published()).isTrue();
        assertThat(after.attempts()).isZero();
    }

    private Outbox outbox(UUID entryId) {
        return sql("""
                SELECT event_type, status, attempts, published_at IS NOT NULL AS published, payload::text AS payload
                  FROM outbox_events WHERE aggregate_id = ?
                """)
                .param(entryId)
                .query((rs, row) -> new Outbox(rs.getString("event_type"), rs.getString("status"),
                        rs.getInt("attempts"), rs.getBoolean("published"), rs.getString("payload")))
                .single();
    }

    private long outboxCount() {
        // Joins the current transaction, if one is active.
        return sql("SELECT count(*) FROM outbox_events").query(Long.class).single();
    }

    private SettlementResponse settlement(UUID entryId) {
        return client.get().uri(ENTRIES + "/{id}/settlement", entryId)
                .exchange()
                .expectStatus().isOk()
                .expectBody(SettlementResponse.class)
                .returnResult().getResponseBody();
    }

    private SettlementResponse awaitSettled(UUID entryId) {
        await().atMost(PATIENCE).until(() -> settlement(entryId).status() == SettlementStatus.SETTLED);
        return settlement(entryId);
    }

    /** Waits until the consumer group has committed past the record. */
    private void awaitConsumed(RecordMetadata record) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            await().atMost(PATIENCE).until(() -> {
                OffsetAndMetadata committed = admin.listConsumerGroupOffsets(GROUP)
                        .partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS)
                        .get(partition);
                return committed != null && committed.offset() > record.offset();
            });
        }
    }

    /** Everything on the topic right now, read without joining a consumer group. */
    private List<ConsumerRecord<String, String>> readAll(String topic) {
        try (Consumer<String, String> consumer = consumers.createConsumer("inspector-" + UUID.randomUUID(), null)) {
            List<TopicPartition> partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            List<ConsumerRecord<String, String>> records = new ArrayList<>();
            await().atMost(PATIENCE).pollInSameThread().until(() -> {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
                return partitions.stream().allMatch(p -> consumer.position(p) >= end.get(p));
            });
            return records;
        }
    }

    private JdbcClient.StatementSpec sql(String statement) {
        return JdbcClient.create(dataSource).sql(statement);
    }

    private static void assertSqlState(String state, Runnable statement) {
        assertThatThrownBy(statement::run)
                .rootCause()
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo(state));
    }
}
