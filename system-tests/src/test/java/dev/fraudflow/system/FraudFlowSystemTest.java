package dev.fraudflow.system;

import dev.fraudflow.cases.CaseServiceApplication;
import dev.fraudflow.risk.RiskServiceApplication;
import dev.fraudflow.transaction.TransactionServiceApplication;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class FraudFlowSystemTest {

    private final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka-native:4.2.1"));
    private final GenericContainer<?> redis = new GenericContainer<>(
            DockerImageName.parse("redis:8.8.0")).withExposedPorts(6379);
    private final PostgreSQLContainer transactionDatabase = new PostgreSQLContainer(
            DockerImageName.parse("postgres:18.4"));
    private final PostgreSQLContainer caseDatabase = new PostgreSQLContainer(
            DockerImageName.parse("postgres:18.4"));
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    private ConfigurableApplicationContext transactionContext;
    private ConfigurableApplicationContext riskContext;
    private ConfigurableApplicationContext caseContext;
    private int transactionPort;
    private int riskPort;
    private int casePort;

    @BeforeAll
    void startSystem() throws IOException {
        Startables.deepStart(Stream.of(kafka, redis, transactionDatabase, caseDatabase)).join();
        transactionPort = freePort();
        riskPort = freePort();
        casePort = freePort();

        riskContext = start(RiskServiceApplication.class, Map.ofEntries(
                Map.entry("server.port", riskPort),
                Map.entry("spring.application.name", "risk-service"),
                Map.entry("spring.kafka.bootstrap-servers", kafka.getBootstrapServers()),
                Map.entry("spring.kafka.consumer.group-id", "risk-system-v1"),
                Map.entry("spring.kafka.consumer.properties.isolation.level", "read_committed"),
                Map.entry("spring.kafka.producer.transaction-id-prefix", "risk-system-${random.uuid}-"),
                Map.entry("spring.kafka.template.allow-non-transactional", true),
                Map.entry("spring.data.redis.host", redis.getHost()),
                Map.entry("spring.data.redis.port", redis.getMappedPort(6379)),
                Map.entry("spring.autoconfigure.exclude", String.join(",",
                        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
                        "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration",
                        "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration")),
                Map.entry("logging.level.root", "WARN")));
        caseContext = start(CaseServiceApplication.class, databaseProperties(
                casePort, caseDatabase, "case-service"));
        transactionContext = start(TransactionServiceApplication.class, databaseProperties(
                transactionPort, transactionDatabase, "transaction-service"));
    }

    @AfterAll
    void stopSystem() {
        close(transactionContext);
        close(caseContext);
        close(riskContext);
        caseDatabase.stop();
        transactionDatabase.stop();
        redis.stop();
        kafka.stop();
    }

    @Test
    void runsAllowReviewResolutionAndBlockFlows() throws Exception {
        assertHealthy(transactionPort);
        assertHealthy(riskPort);
        assertHealthy(casePort);

        UUID allowedCustomer = UUID.randomUUID();
        UUID allowedTransaction = createTransaction(allowedCustomer, 10_000, "device-allow");
        await(() -> transactionStatus(allowedTransaction), "APPROVED");

        UUID reviewCustomer = UUID.randomUUID();
        UUID reviewTransaction = createTransaction(reviewCustomer, 1_000_000, "device-review");
        await(() -> transactionStatus(reviewTransaction), "UNDER_REVIEW");
        JsonNode reviewCase = awaitCase(reviewCustomer, reviewTransaction);
        assertThat(reviewCase.get("status").asText()).isEqualTo("OPEN");

        HttpResponse<String> resolution = post(casePort,
                "/api/v1/cases/" + reviewCase.get("id").asText() + "/resolution",
                "{\"decision\":\"ALLOW\",\"note\":\"system-test\"}",
                Map.of("Idempotency-Key", UUID.randomUUID().toString(),
                        "X-Correlation-Id", UUID.randomUUID().toString()));
        assertThat(resolution.statusCode()).isEqualTo(200);
        await(() -> transactionStatus(reviewTransaction), "APPROVED");

        UUID blockedCustomer = UUID.randomUUID();
        UUID blockedTransaction = createTransaction(blockedCustomer, 2_000_000, "device-block");
        await(() -> transactionStatus(blockedTransaction), "BLOCKED");
        JsonNode blockedCase = awaitCase(blockedCustomer, blockedTransaction);
        assertThat(blockedCase.get("status").asText()).isEqualTo("AUTO_CLOSED");
    }

    private UUID createTransaction(UUID customerId, long amountMinor, String deviceId)
            throws Exception {
        String body = objectMapper.writeValueAsString(Map.of(
                "customerId", customerId,
                "amountMinor", amountMinor,
                "currency", "TRY",
                "paymentInstrumentId", "pi-" + deviceId,
                "ipAddressId", "ip-" + deviceId,
                "deviceId", deviceId,
                "countryCode", "TR"));
        HttpResponse<String> response = post(transactionPort, "/api/v1/transactions", body,
                Map.of("Idempotency-Key", UUID.randomUUID().toString(),
                        "X-Correlation-Id", UUID.randomUUID().toString()));
        assertThat(response.statusCode()).isEqualTo(202);
        return UUID.fromString(objectMapper.readTree(response.body()).get("id").asText());
    }

    private String transactionStatus(UUID transactionId) {
        try {
            HttpResponse<String> response = get(transactionPort,
                    "/api/v1/transactions/" + transactionId);
            return response.statusCode() == 200
                    ? objectMapper.readTree(response.body()).get("status").asText() : null;
        } catch (Exception exception) {
            return null;
        }
    }

    private JsonNode awaitCase(UUID customerId, UUID transactionId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> response = get(casePort,
                        "/api/v1/cases?customerId=" + customerId);
                JsonNode items = objectMapper.readTree(response.body()).get("items");
                for (JsonNode item : items) {
                    if (transactionId.toString().equals(item.get("transactionId").asText())) {
                        return item;
                    }
                }
            } catch (Exception ignored) {
                // The bounded polling loop reports one failure if the case never appears.
            }
            pause();
        }
        throw new AssertionError("Case was not created for transaction " + transactionId);
    }

    private void assertHealthy(int port) throws Exception {
        HttpResponse<String> response = get(port, "/actuator/health");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(response.body()).get("status").asText()).isEqualTo("UP");
    }

    private void await(Supplier<String> actual, String expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (expected.equals(actual.get())) {
                return;
            }
            pause();
        }
        throw new AssertionError("Expected status " + expected + " but got " + actual.get());
    }

    private HttpResponse<String> get(int port, String path)
            throws IOException, InterruptedException {
        return httpClient.send(HttpRequest.newBuilder(uri(port, path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(int port, String path, String body,
                                      Map<String, String> headers)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri(port, path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        headers.forEach(request::header);
        return httpClient.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private Map<String, Object> databaseProperties(int port, PostgreSQLContainer database,
                                                   String serviceName) {
        String migrations = Path.of("..", serviceName, "src", "main", "resources", "db",
                        "migration").toAbsolutePath().normalize().toString().replace('\\', '/');
        return Map.ofEntries(
                Map.entry("server.port", port),
                Map.entry("spring.application.name", serviceName),
                Map.entry("spring.kafka.bootstrap-servers", kafka.getBootstrapServers()),
                Map.entry("spring.kafka.consumer.group-id", serviceName + "-system-v1"),
                Map.entry("spring.datasource.url", database.getJdbcUrl()),
                Map.entry("spring.datasource.username", database.getUsername()),
                Map.entry("spring.datasource.password", database.getPassword()),
                Map.entry("spring.flyway.locations", "filesystem:" + migrations),
                Map.entry("management.health.redis.enabled", false),
                Map.entry("fraudflow.outbox.publish-delay-ms", 100),
                Map.entry("logging.level.root", "WARN"));
    }

    private static ConfigurableApplicationContext start(Class<?> application,
                                                        Map<String, Object> properties) {
        String[] arguments = properties.entrySet().stream()
                .map(entry -> "--" + entry.getKey() + "=" + entry.getValue())
                .toArray(String[]::new);
        return new SpringApplicationBuilder(application)
                .run(arguments);
    }

    private static URI uri(int port, String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void pause() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }

    private static void close(ConfigurableApplicationContext context) {
        if (context != null) {
            context.close();
        }
    }
}
