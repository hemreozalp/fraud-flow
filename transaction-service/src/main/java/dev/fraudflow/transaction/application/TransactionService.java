package dev.fraudflow.transaction.application;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.ReviewResolvedV1;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.contracts.TransactionStatus;
import dev.fraudflow.transaction.api.CreateTransactionRequest;
import dev.fraudflow.transaction.api.TransactionResponse;
import dev.fraudflow.transaction.domain.IdempotencyEntity;
import dev.fraudflow.transaction.domain.IdempotencyId;
import dev.fraudflow.transaction.domain.IdempotencyRepository;
import dev.fraudflow.transaction.domain.TransactionEntity;
import dev.fraudflow.transaction.domain.TransactionRepository;
import dev.fraudflow.transaction.domain.RiskEvidenceEntity;
import dev.fraudflow.transaction.domain.RiskEvidenceRepository;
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
public class TransactionService {

    private static final String CREATE_OPERATION = "CREATE_TRANSACTION";

    private final TransactionRepository transactionRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final RiskEvidenceRepository riskEvidenceRepository;
    private final InboxService inboxService;
    private final TransactionEventPublisher eventPublisher;
    private final ObjectMapper objectMapper;
    private final Clock clock;
    private final TransactionTemplate transactionTemplate;
    private final ConcurrentHashMap<String, ReentrantLock> idempotencyLocks = new ConcurrentHashMap<>();

    public TransactionService(TransactionRepository transactionRepository,
                              IdempotencyRepository idempotencyRepository,
                              RiskEvidenceRepository riskEvidenceRepository,
                              InboxService inboxService,
                              TransactionEventPublisher eventPublisher,
                              ObjectMapper objectMapper,
                              Clock clock,
                              PlatformTransactionManager transactionManager) {
        this.transactionRepository = transactionRepository;
        this.idempotencyRepository = idempotencyRepository;
        this.riskEvidenceRepository = riskEvidenceRepository;
        this.inboxService = inboxService;
        this.eventPublisher = eventPublisher;
        this.objectMapper = objectMapper;
        this.clock = clock;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public CreateTransactionResult create(CreateTransactionRequest request, String idempotencyKey,
                                          UUID correlationId) {
        String requestHash = hash(request);
        ReentrantLock lock = idempotencyLocks.computeIfAbsent(idempotencyKey, ignored -> new ReentrantLock());
        lock.lock();
        try {
            return transactionTemplate.execute(status -> createInTransaction(
                    request, idempotencyKey, requestHash, correlationId));
        } finally {
            lock.unlock();
        }
    }

    @Transactional(readOnly = true)
    public TransactionResponse get(UUID id) {
        return transactionRepository.findById(id)
                .map(TransactionMapper::toResponse)
                .orElseThrow(() -> new ResourceNotFoundException("Transaction not found: " + id));
    }

    @Transactional(readOnly = true)
    public Page<TransactionResponse> search(TransactionStatus status, UUID customerId,
                                            Instant createdFrom, Instant createdTo,
                                            int page, int size) {
        Specification<TransactionEntity> specification = Specification.allOf(
                equalStatus(status),
                equalCustomer(customerId),
                createdAtOrAfter(createdFrom),
                createdAtBefore(createdTo)
        );
        PageRequest pageable = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt"));
        return transactionRepository.findAll(specification, pageable).map(TransactionMapper::toResponse);
    }

    @Transactional
    public void applyRiskDecision(EventEnvelope<RiskDecisionMadeV1> event) {
        if (!inboxService.claim(event.eventId(), event.eventType())) {
            return;
        }
        RiskDecisionMadeV1 decision = event.payload();
        TransactionEntity transaction = transactionRepository.findById(decision.transactionId())
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Transaction not found for risk decision: " + decision.transactionId()));
        Instant receivedAt = clock.instant();
        boolean applied = transaction.applyRiskDecision(decision.decision(), receivedAt);
        riskEvidenceRepository.save(new RiskEvidenceEntity(
                event.eventId(), decision.transactionId(), decision.decision(), decision.score(),
                decision.reasons(), event.occurredAt(), receivedAt, !applied));
    }

    @Transactional
    public void applyReviewResolution(EventEnvelope<ReviewResolvedV1> event) {
        if (!inboxService.claim(event.eventId(), event.eventType())) {
            return;
        }
        ReviewResolvedV1 resolution = event.payload();
        TransactionEntity transaction = transactionRepository.findById(resolution.transactionId())
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Transaction not found for review resolution: " + resolution.transactionId()));
        transaction.applyReviewResolution(resolution.decision(), clock.instant());
    }

    private CreateTransactionResult createInTransaction(CreateTransactionRequest request,
                                                         String idempotencyKey,
                                                         String requestHash,
                                                         UUID correlationId) {
        IdempotencyId id = new IdempotencyId(CREATE_OPERATION, idempotencyKey);
        IdempotencyEntity existing = idempotencyRepository.findById(id).orElse(null);
        if (existing != null) {
            if (!existing.getRequestHash().equals(requestHash)) {
                throw new IdempotencyConflictException(
                        "Idempotency-Key was already used with a different request");
            }
            return new CreateTransactionResult(existing.getResponseStatus(),
                    readResponse(existing.getResponseBody()), existing.getCorrelationId());
        }

        Instant now = clock.instant();
        TransactionEntity transaction = new TransactionEntity(
                UUID.randomUUID(),
                request.customerId(),
                request.amountMinor(),
                request.currency(),
                request.paymentInstrumentId(),
                request.ipAddressId(),
                request.deviceId(),
                request.countryCode(),
                now
        );
        transactionRepository.saveAndFlush(transaction);

        TransactionCreatedV1 payload = new TransactionCreatedV1(
                transaction.getId(),
                transaction.getCustomerId(),
                transaction.getAmountMinor(),
                transaction.getCurrency(),
                transaction.getPaymentInstrumentId(),
                transaction.getIpAddressId(),
                transaction.getDeviceId(),
                transaction.getCountryCode()
        );
        eventPublisher.publish(new EventEnvelope<>(
                UUID.randomUUID(), EventKind.TRANSACTION_CREATED.value(), 1,
                now, correlationId, payload));

        TransactionResponse response = TransactionMapper.toResponse(transaction);
        idempotencyRepository.save(new IdempotencyEntity(
                id, requestHash, 202, writeResponse(response), correlationId, now));
        return new CreateTransactionResult(202, response, correlationId);
    }

    private String hash(CreateTransactionRequest request) {
        Map<String, Object> canonical = new TreeMap<>();
        canonical.put("amountMinor", request.amountMinor());
        canonical.put("countryCode", request.countryCode());
        canonical.put("currency", request.currency());
        canonical.put("customerId", request.customerId());
        canonical.put("deviceId", request.deviceId());
        canonical.put("ipAddressId", request.ipAddressId());
        canonical.put("paymentInstrumentId", request.paymentInstrumentId());
        try {
            byte[] json = objectMapper.writeValueAsString(canonical).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    private String writeResponse(TransactionResponse response) {
        return objectMapper.writeValueAsString(response);
    }

    private TransactionResponse readResponse(String json) {
        return objectMapper.readValue(json, TransactionResponse.class);
    }

    private static Specification<TransactionEntity> equalStatus(TransactionStatus status) {
        return status == null
                ? (root, query, builder) -> builder.conjunction()
                : (root, query, builder) -> builder.equal(root.get("status"), status);
    }

    private static Specification<TransactionEntity> equalCustomer(UUID customerId) {
        return customerId == null ? (root, query, builder) -> builder.conjunction()
                : (root, query, builder) -> builder.equal(root.get("customerId"), customerId);
    }

    private static Specification<TransactionEntity> createdAtOrAfter(Instant createdFrom) {
        return createdFrom == null ? (root, query, builder) -> builder.conjunction()
                : (root, query, builder) -> builder.greaterThanOrEqualTo(root.get("createdAt"), createdFrom);
    }

    private static Specification<TransactionEntity> createdAtBefore(Instant createdTo) {
        return createdTo == null ? (root, query, builder) -> builder.conjunction()
                : (root, query, builder) -> builder.lessThan(root.get("createdAt"), createdTo);
    }
}
