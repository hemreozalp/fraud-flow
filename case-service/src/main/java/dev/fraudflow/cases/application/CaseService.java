package dev.fraudflow.cases.application;

import dev.fraudflow.cases.api.CaseResponse;
import dev.fraudflow.cases.api.ResolveCaseRequest;
import dev.fraudflow.cases.domain.CaseEntity;
import dev.fraudflow.cases.domain.CaseRepository;
import dev.fraudflow.cases.domain.IdempotencyEntity;
import dev.fraudflow.cases.domain.IdempotencyId;
import dev.fraudflow.cases.domain.IdempotencyRepository;
import dev.fraudflow.contracts.CaseStatus;
import dev.fraudflow.contracts.CaseType;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.ReviewResolvedV1;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

@Service
public class CaseService {

    private final CaseRepository caseRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final InboxService inboxService;
    private final CaseEventPublisher eventPublisher;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final TransactionTemplate transactionTemplate;
    private final ConcurrentHashMap<String, ReentrantLock> idempotencyLocks = new ConcurrentHashMap<>();

    public CaseService(CaseRepository caseRepository,
                       IdempotencyRepository idempotencyRepository,
                       InboxService inboxService,
                       CaseEventPublisher eventPublisher,
                       ObjectMapper objectMapper,
                       Clock clock,
                       PlatformTransactionManager transactionManager) {
        this.caseRepository = caseRepository;
        this.idempotencyRepository = idempotencyRepository;
        this.inboxService = inboxService;
        this.eventPublisher = eventPublisher;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    @Transactional
    public void handleRiskDecision(EventEnvelope<RiskDecisionMadeV1> event) {
        if (!inboxService.claim(event.eventId(), event.eventType())) {
            return;
        }
        RiskDecisionMadeV1 decision = event.payload();
        if (decision.decision() == RiskDecision.ALLOW
                || caseRepository.findByTransactionId(decision.transactionId()).isPresent()) {
            return;
        }
        CaseType type = decision.decision() == RiskDecision.REVIEW
                ? CaseType.RISK_REVIEW : CaseType.AUTO_BLOCK;
        CaseStatus status = decision.decision() == RiskDecision.REVIEW
                ? CaseStatus.OPEN : CaseStatus.AUTO_CLOSED;
        caseRepository.save(new CaseEntity(
                UUID.randomUUID(), decision.transactionId(), decision.customerId(), type, status,
                decision.decision(), decision.score(), decision.reasons(), event.occurredAt()));
    }

    @Transactional
    public void handleRiskTimeout(EventEnvelope<RiskEvaluationTimedOutV1> event) {
        if (!inboxService.claim(event.eventId(), event.eventType())
                || caseRepository.findByTransactionId(event.payload().transactionId()).isPresent()) {
            return;
        }
        caseRepository.save(new CaseEntity(
                UUID.randomUUID(), event.payload().transactionId(), event.payload().customerId(),
                CaseType.RISK_TIMEOUT, CaseStatus.OPEN, null, 0, java.util.List.of(),
                event.occurredAt()));
    }

    @Transactional(readOnly = true)
    public CaseResponse get(UUID id) {
        return caseRepository.findById(id).map(CaseMapper::toResponse)
                .orElseThrow(() -> new CaseNotFoundException("Case not found: " + id));
    }

    @Transactional(readOnly = true)
    public Page<CaseResponse> search(CaseStatus status, CaseType type, UUID customerId,
                                     int page, int size) {
        Specification<CaseEntity> specification = Specification.allOf(
                equal("status", status), equal("type", type), equal("customerId", customerId));
        return caseRepository.findAll(specification,
                        PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt")))
                .map(CaseMapper::toResponse);
    }

    public ResolveCaseResult resolve(UUID caseId, ResolveCaseRequest request,
                                     String idempotencyKey, UUID correlationId) {
        String operation = "RESOLVE_CASE:" + caseId;
        String requestHash = hash(request);
        ReentrantLock lock = idempotencyLocks.computeIfAbsent(
                operation + ":" + idempotencyKey, ignored -> new ReentrantLock());
        lock.lock();
        try {
            return transactionTemplate.execute(status -> resolveInTransaction(
                    caseId, request, operation, idempotencyKey, requestHash, correlationId));
        } finally {
            lock.unlock();
        }
    }

    private ResolveCaseResult resolveInTransaction(UUID caseId, ResolveCaseRequest request,
                                                   String operation, String idempotencyKey,
                                                   String requestHash, UUID correlationId) {
        IdempotencyId id = new IdempotencyId(operation, idempotencyKey);
        IdempotencyEntity existing = idempotencyRepository.findById(id).orElse(null);
        if (existing != null) {
            if (!existing.getRequestHash().equals(requestHash)) {
                throw new CaseConflictException(
                        "Idempotency-Key was already used with a different request");
            }
            return new ResolveCaseResult(existing.getResponseStatus(),
                    objectMapper.readValue(existing.getResponseBody(), CaseResponse.class),
                    existing.getCorrelationId());
        }
        if (request.decision() != RiskDecision.ALLOW && request.decision() != RiskDecision.BLOCK) {
            throw new CaseConflictException("Resolution must be ALLOW or BLOCK");
        }
        CaseEntity entity = caseRepository.findById(caseId)
                .orElseThrow(() -> new CaseNotFoundException("Case not found: " + caseId));
        Instant now = clock.instant();
        try {
            entity.resolve(request.decision(), request.note(), now);
        } catch (IllegalStateException exception) {
            throw new CaseConflictException(exception.getMessage());
        }
        caseRepository.saveAndFlush(entity);

        ReviewResolvedV1 payload = new ReviewResolvedV1(
                entity.getId(), entity.getTransactionId(), entity.getCustomerId(), request.decision());
        eventPublisher.publish(new EventEnvelope<>(
                UUID.randomUUID(), EventKind.REVIEW_RESOLVED.value(), 1,
                now, correlationId, payload));

        CaseResponse response = CaseMapper.toResponse(entity);
        idempotencyRepository.save(new IdempotencyEntity(
                id, requestHash, 200, objectMapper.writeValueAsString(response), correlationId, now));
        return new ResolveCaseResult(200, response, correlationId);
    }

    private String hash(ResolveCaseRequest request) {
        Map<String, Object> canonical = new TreeMap<>();
        canonical.put("decision", request.decision());
        canonical.put("note", request.note() == null ? "" : request.note());
        try {
            byte[] json = objectMapper.writeValueAsString(canonical).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    private static <T> Specification<CaseEntity> equal(String attribute, T value) {
        return value == null ? (root, query, builder) -> builder.conjunction()
                : (root, query, builder) -> builder.equal(root.get(attribute), value);
    }
}
