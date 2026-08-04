package dev.fraudflow.transaction.application;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
import dev.fraudflow.contracts.TransactionStatus;
import dev.fraudflow.transaction.domain.TransactionEntity;
import dev.fraudflow.transaction.domain.TransactionRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
public class RiskTimeoutService {

    private final TransactionRepository transactionRepository;
    private final TransactionEventPublisher eventPublisher;
    private final Clock clock;
    private final TransactionTemplate transactionTemplate;
    private final Counter timeoutCounter;

    public RiskTimeoutService(TransactionRepository transactionRepository,
                              TransactionEventPublisher eventPublisher,
                              Clock clock,
                              PlatformTransactionManager transactionManager,
                              MeterRegistry meterRegistry) {
        this.transactionRepository = transactionRepository;
        this.eventPublisher = eventPublisher;
        this.clock = clock;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.timeoutCounter = meterRegistry.counter("fraudflow.risk.timeouts");
    }

    @Scheduled(fixedDelayString = "${fraudflow.risk-timeout.scan-delay-ms:5000}")
    public void scan() {
        Instant cutoff = clock.instant().minus(Duration.ofSeconds(30));
        List<UUID> candidates = transactionRepository
                .findTop100ByStatusAndCreatedAtBeforeOrderByCreatedAtAsc(
                        TransactionStatus.PENDING_RISK, cutoff)
                .stream().map(TransactionEntity::getId).toList();
        for (UUID transactionId : candidates) {
            transactionTemplate.executeWithoutResult(status -> timeout(transactionId, cutoff));
        }
    }

    private void timeout(UUID transactionId, Instant cutoff) {
        TransactionEntity transaction = transactionRepository.findById(transactionId).orElse(null);
        if (transaction == null || transaction.getStatus() != TransactionStatus.PENDING_RISK
                || transaction.getCreatedAt().isAfter(cutoff)) {
            return;
        }
        Instant now = clock.instant();
        transaction.changeStatus(TransactionStatus.UNDER_REVIEW, now);
        RiskEvaluationTimedOutV1 payload = new RiskEvaluationTimedOutV1(
                transaction.getId(), transaction.getCustomerId());
        eventPublisher.publishRiskTimeout(new EventEnvelope<>(
                UUID.randomUUID(), EventKind.RISK_EVALUATION_TIMED_OUT.value(), 1,
                now, UUID.randomUUID(), payload));
        timeoutCounter.increment();
    }
}
