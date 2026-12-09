package dev.giftcard;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = "giftcard.outbox.enabled=false")
@Testcontainers
class RedemptionOutboxTest {
    private static final String TOPIC = "giftcard.events";

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.2")
            .withStartupAttempts(3);

    @DynamicPropertySource
    static void configureContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("giftcard.outbox.topic", () -> TOPIC);
    }

    @Autowired
    CardService cards;
    @Autowired
    RedemptionOutbox outbox;
    @Autowired
    JdbcClient jdbc;
    @Autowired
    JsonMapper json;
    @Autowired
    TransactionTemplate transaction;

    @Test
    void committedRedemptionIsPublishedAfterKafkaRecovers() {
        var card = cards.issue(100);
        var docker = DockerClientFactory.instance().client();
        CardService.Operation operation;

        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            operation = cards.redeem(card.id(), 80, "outage");
            assertThat(cards.redeem(card.id(), 80, "outage")).isEqualTo(operation);
            assertThat(cards.balance(card.id()).balance()).isEqualTo(20);
            assertThatThrownBy(outbox::publishNext).isInstanceOf(RuntimeException.class);
            assertThat(jdbc.sql("""
                    SELECT published_at IS NULL FROM redemption_outbox WHERE event_id = ?
                    """).param(operation.id()).query(Boolean.class).single()).isTrue();
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        await().ignoreExceptions().atMost(Duration.ofSeconds(30)).until(outbox::publishNext);
        assertThat(outbox.publishNext()).isFalse();
        assertThat(jdbc.sql("SELECT count(*) FROM redemption_outbox WHERE card_id = ?")
                .param(card.id()).query(Long.class).single()).isEqualTo(1);

        try (var consumer = new KafkaConsumer<>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()),
                new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(TOPIC, Duration.ofSeconds(10)).stream()
                    .map(partition -> new TopicPartition(TOPIC, partition.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            await().pollInSameThread().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofSeconds(1));
                assertThat(records).anySatisfy(record -> {
                    var event = json.readTree(record.value());
                    assertThat(record.key()).isEqualTo(card.id().toString());
                    assertThat(event.path("type").asText()).isEqualTo("CardRedeemed");
                    assertThat(event.path("schemaVersion").asInt()).isEqualTo(1);
                    assertThat(event.path("eventId").asText()).isEqualTo(operation.id().toString());
                    assertThat(event.path("cardId").asText()).isEqualTo(card.id().toString());
                    assertThat(event.path("amount").asLong()).isEqualTo(80);
                    assertThat(event.path("balanceAfter").asLong()).isEqualTo(20);
                    assertThat(Instant.parse(event.path("occurredAt").asText())).isEqualTo(operation.occurredAt());
                });
            });
        }
    }

    @Test
    void rollingBackRedemptionAlsoRollsBackItsOutboxEvent() {
        var card = cards.issue(100);
        transaction.executeWithoutResult(status -> {
            cards.redeem(card.id(), 80, "roll-back");
            status.setRollbackOnly();
        });

        assertThat(cards.balance(card.id()).balance()).isEqualTo(100);
        assertThat(cards.history(card.id(), 10, 0)).extracting(CardService.Operation::type).containsExactly("ISSUED");
        assertThat(jdbc.sql("SELECT count(*) FROM redemption_outbox WHERE card_id = ?")
                .param(card.id()).query(Long.class).single()).isZero();
    }
}
