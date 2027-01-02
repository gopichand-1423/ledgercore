package com.ledgercore.outbox;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Relays PENDING outbox rows to Kafka. A batch is one transaction: rows stay
 * locked (and skipped by other relays) until the broker has acknowledged them
 * and they are marked. A crash in between publishes again, so delivery is
 * at least once and consumers must be idempotent.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    public record BatchResult(int published, int failed) {
    }

    private record Pending(UUID id, UUID aggregateId, String payload, int attempts) {
    }

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxProperties properties;
    private final TransactionTemplate transaction;

    OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka, OutboxProperties properties,
            PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.properties = properties;
        this.transaction = new TransactionTemplate(transactionManager);
        this.transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    /** Publishes full batches until the backlog is drained or something fails. */
    public void publishPending() {
        BatchResult result;
        do {
            result = publishBatch();
        } while (result.published() == properties.batchSize() && !Thread.currentThread().isInterrupted());
    }

    /**
     * Claims and publishes one batch. Stops at the first failure, leaving the rest
     * untouched: during a broker outage this keeps the transaction short and does
     * not use up the attempts of every waiting row at once.
     */
    public BatchResult publishBatch() {
        return transaction.execute(status -> {
            int published = 0;
            for (Pending event : claim()) {
                try {
                    // The key keeps all events of one entry on one partition.
                    kafka.send(properties.topic(), event.aggregateId().toString(), event.payload())
                            .get(properties.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    // Shutting down: not the event's fault, so no attempt is counted.
                    Thread.currentThread().interrupt();
                    break;
                } catch (ExecutionException | TimeoutException | KafkaException
                        | org.apache.kafka.common.KafkaException e) {
                    recordFailure(event, e);
                    return new BatchResult(published, 1);
                }
                markPublished(event);
                published++;
            }
            return new BatchResult(published, 0);
        });
    }

    private List<Pending> claim() {
        return jdbc.sql("""
                SELECT id, aggregate_id, payload::text AS payload, attempts
                  FROM outbox_events
                 WHERE status = 'PENDING' AND next_attempt_at <= now()
                 ORDER BY next_attempt_at, created_at, id
                 LIMIT ?
                   FOR UPDATE SKIP LOCKED
                """)
                .param(properties.batchSize())
                .query((rs, row) -> new Pending(
                        rs.getObject("id", UUID.class),
                        rs.getObject("aggregate_id", UUID.class),
                        rs.getString("payload"),
                        rs.getInt("attempts")))
                .list();
    }

    private void markPublished(Pending event) {
        jdbc.sql("""
                UPDATE outbox_events SET status = 'PUBLISHED', published_at = clock_timestamp()
                 WHERE id = ?
                """)
                .param(event.id())
                .update();
    }

    private void recordFailure(Pending event, Exception cause) {
        int attempts = event.attempts() + 1;
        boolean exhausted = attempts >= properties.maxAttempts();
        jdbc.sql("""
                UPDATE outbox_events
                   SET attempts = ?, status = ?,
                       next_attempt_at = clock_timestamp() + ? * INTERVAL '1 millisecond'
                 WHERE id = ?
                """)
                .param(attempts)
                .param(exhausted ? "FAILED" : "PENDING")
                .param(properties.backoffAfter(attempts).toMillis())
                .param(event.id())
                .update();
        if (exhausted) {
            log.error("Outbox event {} FAILED after {} attempts", event.id(), attempts, cause);
        } else {
            log.warn("Outbox event {} not published (attempt {})", event.id(), attempts, cause);
        }
    }
}
