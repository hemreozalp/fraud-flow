package dev.fraudflow.cases;

import dev.fraudflow.cases.domain.CaseEntity;
import dev.fraudflow.cases.domain.CaseRepository;
import dev.fraudflow.cases.domain.IdempotencyRepository;
import dev.fraudflow.cases.infrastructure.OutboxPublisher;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.contracts.RiskReason;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Import(TestcontainersConfiguration.class)
@AutoConfigureMockMvc
@SpringBootTest(properties = "fraudflow.outbox.publish-delay-ms=600000")
class CaseFlowIntegrationTests {

    @Autowired
    MockMvc mockMvc;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    KafkaConnectionDetails kafkaConnectionDetails;

    @Autowired
    CaseRepository caseRepository;

    @Autowired
    IdempotencyRepository idempotencyRepository;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    OutboxPublisher outboxPublisher;

    KafkaConsumer<String, String> reviewConsumer;

    @BeforeEach
    void setUp() {
        jdbcTemplate.update("DELETE FROM outbox_events");
        idempotencyRepository.deleteAll();
        caseRepository.deleteAll();
        reviewConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", kafkaConnectionDetails.getConsumer().getBootstrapServers()),
                ConsumerConfig.GROUP_ID_CONFIG, "case-flow-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ));
        reviewConsumer.subscribe(List.of(EventTopic.REVIEW_RESOLVED.value()));
    }

    @AfterEach
    void tearDown() {
        reviewConsumer.close();
    }

    @Test
    void createsReviewsAndResolvesCaseIdempotently() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();
        publishRiskDecision(customerId, transactionId, RiskDecision.REVIEW, 50);

        CaseEntity entity = awaitCase(transactionId);
        UUID correlationId = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        String resolution = "{\"decision\":\"ALLOW\",\"note\":\"verified\"}";

        mockMvc.perform(get("/api/v1/cases/{id}", entity.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("OPEN"));

        mockMvc.perform(post("/api/v1/cases/{id}/resolution", entity.getId())
                        .header("Idempotency-Key", idempotencyKey)
                        .header("X-Correlation-Id", correlationId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(resolution))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Correlation-Id", correlationId.toString()))
                .andExpect(jsonPath("$.status").value("RESOLVED"))
                .andExpect(jsonPath("$.resolutionDecision").value("ALLOW"));

        mockMvc.perform(post("/api/v1/cases/{id}/resolution", entity.getId())
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(resolution))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Correlation-Id", correlationId.toString()));

        mockMvc.perform(post("/api/v1/cases/{id}/resolution", entity.getId())
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"decision\":\"BLOCK\"}"))
                .andExpect(status().isConflict());

        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events", Long.class)).isEqualTo(1L);
        assertThat(outboxPublisher.publishBatch()).isEqualTo(1);
        ConsumerRecord<String, String> record = matchingResolution(transactionId);
        JsonNode envelope = objectMapper.readTree(record.value());
        assertThat(envelope.get("correlationId").asText()).isEqualTo(correlationId.toString());
        assertThat(envelope.get("payload").get("decision").asText()).isEqualTo("ALLOW");
    }

    @Test
    void createsAutoClosedBlockAndNoCaseForAllow() throws Exception {
        UUID blockedTransaction = UUID.randomUUID();
        publishRiskDecision(UUID.randomUUID(), blockedTransaction, RiskDecision.BLOCK, 85);
        CaseEntity blockedCase = awaitCase(blockedTransaction);

        assertThat(blockedCase.getStatus().name()).isEqualTo("AUTO_CLOSED");
        mockMvc.perform(post("/api/v1/cases/{id}/resolution", blockedCase.getId())
                        .header("Idempotency-Key", UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"decision\":\"ALLOW\"}"))
                .andExpect(status().isConflict());

        UUID allowedTransaction = UUID.randomUUID();
        publishRiskDecision(UUID.randomUUID(), allowedTransaction, RiskDecision.ALLOW, 0);
        Thread.sleep(500);
        assertThat(caseRepository.findByTransactionId(allowedTransaction)).isEmpty();
    }

    @Test
    void createsOneOpenTimeoutCaseForDuplicateEvent() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();
        EventEnvelope<RiskEvaluationTimedOutV1> event = new EventEnvelope<>(
                UUID.randomUUID(), EventKind.RISK_EVALUATION_TIMED_OUT.value(), 1,
                Instant.now(), UUID.randomUUID(),
                new RiskEvaluationTimedOutV1(transactionId, customerId));
        String json = objectMapper.writeValueAsString(event);

        kafkaTemplate.send(EventTopic.RISK_EVALUATION_TIMED_OUT.value(),
                customerId.toString(), json).get(10, TimeUnit.SECONDS);
        kafkaTemplate.send(EventTopic.RISK_EVALUATION_TIMED_OUT.value(),
                customerId.toString(), json).get(10, TimeUnit.SECONDS);

        CaseEntity timeoutCase = awaitCase(transactionId);
        assertThat(timeoutCase.getType().name()).isEqualTo("RISK_TIMEOUT");
        assertThat(timeoutCase.getStatus().name()).isEqualTo("OPEN");
        assertThat(caseRepository.count()).isEqualTo(1);
    }

    private void publishRiskDecision(UUID customerId, UUID transactionId,
                                     RiskDecision decision, int score) throws Exception {
        RiskDecisionMadeV1 payload = new RiskDecisionMadeV1(
                transactionId, customerId, decision, score,
                decision == RiskDecision.ALLOW ? List.of() : List.of(RiskReason.HIGH_VALUE_TRANSACTION));
        EventEnvelope<RiskDecisionMadeV1> event = new EventEnvelope<>(
                UUID.randomUUID(), EventKind.RISK_DECISION_MADE.value(), 1,
                Instant.now(), UUID.randomUUID(), payload);
        kafkaTemplate.send(EventTopic.RISK_DECISION_MADE.value(), customerId.toString(),
                        objectMapper.writeValueAsString(event))
                .get(10, TimeUnit.SECONDS);
    }

    private CaseEntity awaitCase(UUID transactionId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            CaseEntity entity = caseRepository.findByTransactionId(transactionId).orElse(null);
            if (entity != null) {
                return entity;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError(exception);
            }
        }
        throw new AssertionError("Case was not created");
    }

    private ConsumerRecord<String, String> matchingResolution(UUID transactionId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = reviewConsumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                JsonNode json = objectMapper.readTree(record.value());
                if (transactionId.toString().equals(
                        json.get("payload").get("transactionId").asText())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Review resolution event was not received");
    }
}
