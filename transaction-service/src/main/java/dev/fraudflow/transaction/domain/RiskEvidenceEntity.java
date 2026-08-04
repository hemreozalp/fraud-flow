package dev.fraudflow.transaction.domain;

import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "risk_evidence")
public class RiskEvidenceEntity {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "transaction_id", nullable = false)
    private UUID transactionId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    private RiskDecision decision;

    @Column(nullable = false)
    private int score;

    @Column(nullable = false, columnDefinition = "text")
    private String reasons;

    @Column(name = "event_occurred_at", nullable = false)
    private Instant eventOccurredAt;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    @Column(nullable = false)
    private boolean late;

    protected RiskEvidenceEntity() {
    }

    public RiskEvidenceEntity(UUID eventId, UUID transactionId, RiskDecision decision,
                              int score, List<RiskReason> reasons, Instant eventOccurredAt,
                              Instant receivedAt, boolean late) {
        this.eventId = eventId;
        this.transactionId = transactionId;
        this.decision = decision;
        this.score = score;
        this.reasons = reasons == null ? ""
                : String.join(",", reasons.stream().map(Enum::name).toList());
        this.eventOccurredAt = eventOccurredAt;
        this.receivedAt = receivedAt;
        this.late = late;
    }

    public boolean isLate() {
        return late;
    }
}
