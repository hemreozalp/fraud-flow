package dev.fraudflow.transaction;

import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.transaction.domain.IdempotencyRepository;
import dev.fraudflow.transaction.domain.TransactionRepository;
import dev.fraudflow.transaction.domain.RiskEvidenceRepository;
import dev.fraudflow.transaction.infrastructure.OutboxPublisher;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
@SpringBootTest(properties = "fraudflow.outbox.publish-delay-ms=600000")
class TransactionApiIntegrationTests {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    TransactionRepository transactionRepository;

    @Autowired
    IdempotencyRepository idempotencyRepository;

    @Autowired
    RiskEvidenceRepository riskEvidenceRepository;

    @Autowired
    KafkaConnectionDetails kafkaConnectionDetails;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    OutboxPublisher outboxPublisher;

    KafkaConsumer<String, String> consumer;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("DELETE FROM outbox_events");
        idempotencyRepository.deleteAll();
        riskEvidenceRepository.deleteAll();
        transactionRepository.deleteAll();
        consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", kafkaConnectionDetails.getConsumer().getBootstrapServers()),
                ConsumerConfig.GROUP_ID_CONFIG, "transaction-api-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ));
        consumer.subscribe(List.of(EventTopic.TRANSACTION_CREATED.value()));
    }

    @AfterEach
    void tearDown() {
        consumer.close();
    }

    @Test
    void createsAndPublishesAnIdempotentTransaction() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        String request = request(customerId, "TRY");

        String response = mockMvc.perform(post("/api/v1/transactions")
                        .header("Idempotency-Key", idempotencyKey)
                        .header("X-Correlation-Id", correlationId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isAccepted())
                .andExpect(header().string("X-Correlation-Id", correlationId.toString()))
                .andExpect(jsonPath("$.status").value("PENDING_RISK"))
                .andReturn().getResponse().getContentAsString();

        UUID transactionId = UUID.fromString(objectMapper.readTree(response).get("id").asText());

        mockMvc.perform(post("/api/v1/transactions")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isAccepted())
                .andExpect(header().string("X-Correlation-Id", correlationId.toString()))
                .andExpect(jsonPath("$.id").value(transactionId.toString()));

        mockMvc.perform(get("/api/v1/transactions/{id}", transactionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.customerId").value(customerId.toString()));

        mockMvc.perform(get("/api/v1/transactions")
                        .param("customerId", customerId.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1));

        assertThat(transactionRepository.count()).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events", Long.class)).isEqualTo(1L);
        assertThat(outboxPublisher.publishBatch()).isEqualTo(1);
        ConsumerRecord<String, String> record = matchingRecord(customerId.toString(), transactionId);
        assertThat(record.key()).isEqualTo(customerId.toString());
        JsonNode envelope = objectMapper.readTree(record.value());
        assertThat(envelope.get("eventVersion").asInt()).isEqualTo(1);
        assertThat(envelope.get("correlationId").asText()).isEqualTo(correlationId.toString());

        jdbcTemplate.update("UPDATE outbox_events SET published_at = NULL");
        assertThat(outboxPublisher.publishBatch()).isEqualTo(1);
        ConsumerRecord<String, String> replay = matchingRecord(customerId.toString(), transactionId);
        assertThat(objectMapper.readTree(replay.value()).get("eventId").asText())
                .isEqualTo(envelope.get("eventId").asText());
    }

    @Test
    void rejectsIdempotencyConflictAndUnsupportedCurrency() throws Exception {
        String idempotencyKey = UUID.randomUUID().toString();

        mockMvc.perform(post("/api/v1/transactions")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request(UUID.randomUUID(), "TRY")))
                .andExpect(status().isAccepted());

        mockMvc.perform(post("/api/v1/transactions")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request(UUID.randomUUID(), "TRY")))
                .andExpect(status().isConflict());

        mockMvc.perform(post("/api/v1/transactions")
                        .header("Idempotency-Key", UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request(UUID.randomUUID(), "EUR")))
                .andExpect(status().isBadRequest());

        mockMvc.perform(get("/api/v1/transactions")
                        .header("X-Correlation-Id", "not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(header().exists("X-Correlation-Id"))
                .andExpect(jsonPath("$.status").value(400));
    }

    private ConsumerRecord<String, String> matchingRecord(String customerId, UUID transactionId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                JsonNode json = objectMapper.readTree(record.value());
                if (customerId.equals(record.key())
                        && transactionId.toString().equals(json.get("payload").get("transactionId").asText())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Matching transaction event was not received");
    }

    private String request(UUID customerId, String currency) {
        return objectMapper.writeValueAsString(Map.of(
                "customerId", customerId,
                "amountMinor", 125_00,
                "currency", currency,
                "paymentInstrumentId", "pi_test_001",
                "ipAddressId", "ip_test_001",
                "deviceId", "device_test_001",
                "countryCode", "TR"
        ));
    }
}
