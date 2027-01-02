package com.ledgercore.settlement;

import com.ledgercore.outbox.InvalidEventException;
import com.ledgercore.outbox.LedgerEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

@Component
class SettlementListener {

    private final SettlementService settlements;
    private final ObjectReader events;

    SettlementListener(SettlementService settlements, JsonMapper json) {
        this.settlements = settlements;
        // The API is strict about unknown fields; a consumer must accept newer producers.
        this.events = json.readerFor(LedgerEvent.class).without(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    @KafkaListener(topics = "${ledgercore.outbox.topic:ledger.events}")
    void onEvent(ConsumerRecord<String, String> record) {
        settlements.settle(parse(record.value()));
    }

    private LedgerEvent parse(String value) {
        if (value == null) {
            throw new InvalidEventException("Empty event");
        }
        LedgerEvent event;
        try {
            event = events.readValue(value);
        } catch (JacksonException e) {
            throw new InvalidEventException("Unreadable event", e);
        }
        if (event == null || event.eventId() == null || event.journalEntryId() == null
                || event.eventType() == null) {
            throw new InvalidEventException("Event is missing required fields");
        }
        return event;
    }
}
