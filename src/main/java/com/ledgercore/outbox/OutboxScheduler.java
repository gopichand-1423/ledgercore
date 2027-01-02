package com.ledgercore.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/** Polls the outbox. Set {@code ledgercore.outbox.scheduling-enabled=false} to turn it off. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "ledgercore.outbox.scheduling-enabled", havingValue = "true", matchIfMissing = true)
class OutboxScheduler {

    private final OutboxPublisher publisher;

    OutboxScheduler(OutboxPublisher publisher) {
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${ledgercore.outbox.poll-interval:500ms}")
    void relay() {
        publisher.publishPending();
    }
}
