package com.ledgercore.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/** Topics, and what happens to a message the consumer cannot process. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxProperties.class)
class KafkaPipelineConfiguration {

    static final String DEAD_LETTER_SUFFIX = ".DLT";

    @Bean
    NewTopic ledgerEventsTopic(OutboxProperties properties) {
        return TopicBuilder.name(properties.topic()).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic ledgerEventsDeadLetterTopic(OutboxProperties properties) {
        return TopicBuilder.name(properties.topic() + DEAD_LETTER_SUFFIX).partitions(1).replicas(1).build();
    }

    /** Boot applies this to every listener. Retries, then parks the record instead of dropping it. */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafka) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafka,
                // A negative partition lets the producer choose one.
                (record, error) -> new TopicPartition(record.topic() + DEAD_LETTER_SUFFIX, -1));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000, 5));
        // Bad input does not improve with retries.
        handler.addNotRetryableExceptions(InvalidEventException.class);
        return handler;
    }
}
