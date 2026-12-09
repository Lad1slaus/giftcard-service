package dev.giftcard;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class CardApiTest {
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @LocalServerPort
    int port;
    @Autowired
    JsonMapper json;
    @Autowired
    DataSource datasource;
    @Autowired
    JdbcClient jdbc;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void onlyOneOfTwoConcurrentRedemptionsCanSpendEighty() throws Exception {
        String card = issue(100);

        try (var workers = Executors.newFixedThreadPool(2); Connection gate = datasource.getConnection()) {
            gate.setAutoCommit(false);
            try (var lock = gate.prepareStatement("SELECT id FROM gift_card WHERE id = ? FOR UPDATE")) {
                lock.setObject(1, UUID.fromString(card));
                lock.executeQuery().close();
            }
            var first = workers.submit(() -> redeem(card, 80, "first"));
            var second = workers.submit(() -> redeem(card, 80, "second"));
            try {
                // Let both HTTP handlers reach PostgreSQL before either can acquire the card lock.
                await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(jdbc.sql("""
                        SELECT count(*) FROM pg_stat_activity
                        WHERE pid <> pg_backend_pid() AND wait_event_type = 'Lock'
                          AND query LIKE 'SELECT balance FROM gift_card WHERE id = % FOR UPDATE'
                        """).query(Long.class).single()).isEqualTo(2));
            } finally {
                gate.rollback();
            }

            var responses = java.util.List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertThat(responses).extracting(Response::status).containsExactlyInAnyOrder(200, 409);
            var rejected = responses.stream().filter(response -> response.status() == 409).findFirst().orElseThrow();
            assertThat(rejected.body().path("code").asText()).isEqualTo("INSUFFICIENT_BALANCE");
        }

        assertThat(get("/cards/" + card).body().path("balance").asLong()).isEqualTo(20);
        JsonNode operations = get("/cards/" + card + "/operations").body();
        assertThat(operations).hasSize(2);
        assertThat(operations.path(0).path("balanceAfter").asLong()).isEqualTo(20);
        assertThat(operations.path(0).path("type").asText()).isEqualTo("REDEEMED");
        assertThat(operations.path(1).path("type").asText()).isEqualTo("ISSUED");
    }

    @Test
    void retryReturnsOriginalOperationWithoutSpendingAgain() throws Exception {
        String card = issue(100);
        var original = redeem(card, 80, "network-retry");
        assertThat(original.status()).isEqualTo(200);
        assertThat(original.body().path("balanceAfter").asLong()).isEqualTo(20);
        assertThat(redeem(card, 10, "later-purchase").status()).isEqualTo(200);

        var retry = redeem(card, 80, "network-retry");
        assertThat(retry.status()).isEqualTo(200);
        assertThat(retry.body()).isEqualTo(original.body());

        var reused = redeem(card, 5, "network-retry");
        assertThat(reused.status()).isEqualTo(409);
        assertThat(reused.body().path("code").asText()).isEqualTo("IDEMPOTENCY_KEY_REUSED");
        assertThat(get("/cards/" + card).body().path("balance").asLong()).isEqualTo(10);
        assertThat(get("/cards/" + card + "/operations").body()).hasSize(3);
    }

    private String issue(long amount) throws Exception {
        var response = post("/cards", amount, null);
        assertThat(response.status()).isEqualTo(201);
        assertThat(response.body().path("balance").asLong()).isEqualTo(amount);
        return UUID.fromString(response.body().path("id").asText()).toString();
    }

    private Response redeem(String card, long amount, String key) throws Exception {
        return post("/cards/" + card + "/redemptions", amount, key);
    }

    private Response post(String path, long amount, String key) throws Exception {
        var builder = request(path).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"amount\":" + amount + "}"));
        if (key != null) {
            builder.header("Idempotency-Key", key);
        }
        return send(builder);
    }

    private Response get(String path) throws Exception {
        return send(request(path).GET());
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(20));
    }

    private Response send(HttpRequest.Builder builder) throws Exception {
        var response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), json.readTree(response.body()));
    }

    private record Response(int status, JsonNode body) {}
}
