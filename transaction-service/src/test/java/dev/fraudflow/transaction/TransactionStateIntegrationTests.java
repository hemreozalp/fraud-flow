package dev.fraudflow.transaction;

import dev.fraudflow.contracts.Currency;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.ReviewResolvedV1;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.contracts.RiskReason;
import dev.fraudflow.contracts.TransactionStatus;
import dev.fraudflow.transaction.domain.IdempotencyRepository;
import dev.fraudflow.transaction.domain.RiskEvidenceRepository;
import dev.fraudflow.transaction.domain.TransactionEntity;
import dev.fraudflow.transaction.domain.TransactionRepository;
import dev.fraudflow.transaction.application.RiskTimeoutService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransactionStateIntegrationTests {

    @Autowired
    TransactionRepository transactionRepository;

    @Autowired
    RiskEvidenceRepository riskEvidenceRepository;

    @Autowired
    IdempotencyRepository idempotencyRepository;

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    RiskTimeoutService riskTimeoutService;

    @BeforeEach
    void setUp() {
        idempotencyRepository.deleteAll();
        riskEvidenceRepository.deleteAll();
        transactionRepository.deleteAll();
    }

    @Test
    void appliesRiskEvidenceOnceAndThenManualResolution() throws Exception {
        UUID customerId = UUID.randomUUID();
        TransactionEntity transaction = savePending(customerId);
        UUID riskEventId = UUID.randomUUID();
        RiskDecisionMadeV1 decision = new RiskDecisionMadeV1(
                transaction.getId(), customerId, RiskDecision.REVIEW, 50,
                List.of(RiskReason.HIGH_VALUE_TRANSACTION, RiskReason.NEW_DEVICE_HIGH_VALUE));
        EventEnvelope<RiskDecisionMadeV1> riskEvent = new EventEnvelope<>(
                riskEventId, EventKind.RISK_DECISION_MADE.value(), 1,
                Instant.now(), UUID.randomUUID(), decision);

        send(EventTopic.RISK_DECISION_MADE, customerId, riskEvent);
        awaitStatus(transaction.getId(), TransactionStatus.UNDER_REVIEW);
        send(EventTopic.RISK_DECISION_MADE, customerId, riskEvent);
        awaitEvidenceCount(transaction.getId(), 1);

        ReviewResolvedV1 resolution = new ReviewResolvedV1(
                UUID.randomUUID(), transaction.getId(), customerId, RiskDecision.ALLOW);
        send(EventTopic.REVIEW_RESOLVED, customerId, new EventEnvelope<>(
                UUID.randomUUID(), EventKind.REVIEW_RESOLVED.value(), 1,
                Instant.now(), UUID.randomUUID(), resolution));

        TransactionEntity resolved = awaitStatus(transaction.getId(), TransactionStatus.APPROVED);
        assertThat(resolved.getVersion()).isGreaterThanOrEqualTo(2);
        assertThat(riskEvidenceRepository.countByTransactionId(transaction.getId())).isEqualTo(1);
    }

    @Test
    void appliesAllowAndBlockDecisions() throws Exception {
        TransactionEntity allowed = savePending(UUID.randomUUID());
        publishDecision(allowed, RiskDecision.ALLOW, 0);
        awaitStatus(allowed.getId(), TransactionStatus.APPROVED);

        TransactionEntity blocked = savePending(UUID.randomUUID());
        publishDecision(blocked, RiskDecision.BLOCK, 85);
        awaitStatus(blocked.getId(), TransactionStatus.BLOCKED);
    }

    @Test
    void timesOutAndKeepsLateRiskAsEvidence() throws Exception {
        UUID customerId = UUID.randomUUID();
        Instant createdAt = Instant.now().minusSeconds(31);
        TransactionEntity transaction = transactionRepository.saveAndFlush(new TransactionEntity(
                UUID.randomUUID(), customerId, 100_00, Currency.TRY,
                "pi-test", "ip-test", "device-test", "TR", createdAt));

        riskTimeoutService.scan();
        awaitStatus(transaction.getId(), TransactionStatus.UNDER_REVIEW);
        publishDecision(transaction, RiskDecision.ALLOW, 0);
        awaitEvidenceCount(transaction.getId(), 1);

        assertThat(transactionRepository.findById(transaction.getId()).orElseThrow().getStatus())
                .isEqualTo(TransactionStatus.UNDER_REVIEW);
        assertThat(riskEvidenceRepository.findAll()).singleElement()
                .extracting(evidence -> evidence.isLate()).isEqualTo(true);
    }

    private TransactionEntity savePending(UUID customerId) {
        Instant now = Instant.now();
        return transactionRepository.saveAndFlush(new TransactionEntity(
                UUID.randomUUID(), customerId, 100_00, Currency.TRY,
                "pi-test", "ip-test", "device-test", "TR", now));
    }

    private void publishDecision(TransactionEntity transaction, RiskDecision decision,
                                 int score) throws Exception {
        RiskDecisionMadeV1 payload = new RiskDecisionMadeV1(
                transaction.getId(), transaction.getCustomerId(), decision, score, List.of());
        send(EventTopic.RISK_DECISION_MADE, transaction.getCustomerId(), new EventEnvelope<>(
                UUID.randomUUID(), EventKind.RISK_DECISION_MADE.value(), 1,
                Instant.now(), UUID.randomUUID(), payload));
    }

    private void send(EventTopic topic, UUID customerId, Object event) throws Exception {
        kafkaTemplate.send(topic.value(), customerId.toString(), objectMapper.writeValueAsString(event))
                .get(10, TimeUnit.SECONDS);
    }

    private TransactionEntity awaitStatus(UUID transactionId, TransactionStatus status) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            TransactionEntity entity = transactionRepository.findById(transactionId).orElseThrow();
            if (entity.getStatus() == status) {
                return entity;
            }
            pause();
        }
        throw new AssertionError("Transaction did not reach status " + status);
    }

    private void awaitEvidenceCount(UUID transactionId, long expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            if (riskEvidenceRepository.countByTransactionId(transactionId) == expected) {
                return;
            }
            pause();
        }
        throw new AssertionError("Risk evidence count did not reach " + expected);
    }

    private static void pause() {
        try {
            Thread.sleep(50);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }
}
