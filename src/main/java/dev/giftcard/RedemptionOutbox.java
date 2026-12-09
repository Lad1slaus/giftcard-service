package dev.giftcard;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Component
class RedemptionOutbox {
    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    RedemptionOutbox(JdbcClient jdbc, JsonMapper json, KafkaTemplate<String, String> kafka,
            @Value("${giftcard.outbox.topic}") String topic) {
        this.jdbc = jdbc;
        this.json = json;
        this.kafka = kafka;
        this.topic = topic;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(UUID cardId, CardService.Operation operation) {
        var event = new CardRedeemed(operation.id(), "CardRedeemed", 1, cardId, operation.amount(),
                operation.balanceAfter(), operation.occurredAt());
        jdbc.sql("""
                INSERT INTO redemption_outbox (event_id, card_id, payload)
                VALUES (?, ?, CAST(? AS jsonb))
                """).params(event.eventId(), cardId, json.writeValueAsString(event)).update();
    }

    @Transactional
    public boolean publishNext() {
        var pending = jdbc.sql("""
                SELECT event_id, card_id, payload::text AS payload
                FROM redemption_outbox
                WHERE published_at IS NULL
                ORDER BY position LIMIT 1 FOR UPDATE SKIP LOCKED
                """).query((row, number) -> new PendingEvent(
                row.getObject("event_id", UUID.class),
                row.getObject("card_id", UUID.class),
                row.getString("payload")
        )).optional();
        if (pending.isEmpty()) {
            return false;
        }

        var event = pending.get();
        try {
            kafka.send(topic, event.cardId().toString(), event.payload()).get(6, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted publishing event " + event.id(), failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("Kafka did not acknowledge event " + event.id(), failure);
        }
        jdbc.sql("UPDATE redemption_outbox SET published_at = clock_timestamp() WHERE event_id = ?")
                .param(event.id()).update();
        return true;
    }

    private record PendingEvent(UUID id, UUID cardId, String payload) {}

    private record CardRedeemed(UUID eventId, String type, int schemaVersion, UUID cardId,
                                long amount, long balanceAfter, Instant occurredAt) {}
}
