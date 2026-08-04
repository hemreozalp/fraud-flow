package dev.fraudflow.cases.domain;

import dev.fraudflow.contracts.CaseStatus;
import dev.fraudflow.contracts.CaseType;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "cases")
public class CaseEntity {

    @Id
    private UUID id;

    @Column(name = "transaction_id", nullable = false, unique = true)
    private UUID transactionId;

    @Column(name = "customer_id", nullable = false)
    private UUID customerId;

    @Enumerated(EnumType.STRING)
    @Column(name = "case_type", nullable = false, length = 32)
    private CaseType type;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private CaseStatus status;

    @Enumerated(EnumType.STRING)
    @Column(name = "risk_decision", nullable = false, length = 16)
    private RiskDecision riskDecision;

    @Column(name = "risk_score", nullable = false)
    private int riskScore;

    @Column(name = "risk_reasons", nullable = false, columnDefinition = "text")
    private String riskReasons;

    @Enumerated(EnumType.STRING)
    @Column(name = "resolution_decision", length = 16)
    private RiskDecision resolutionDecision;

    @Column(name = "resolution_note", length = 1000)
    private String resolutionNote;

    @Version
    private long version;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Column(name = "resolved_at")
    private Instant resolvedAt;

    protected CaseEntity() {
    }

    public CaseEntity(UUID id, UUID transactionId, UUID customerId, CaseType type,
                      CaseStatus status, RiskDecision riskDecision, int riskScore,
                      List<RiskReason> riskReasons, Instant createdAt) {
        this.id = id;
        this.transactionId = transactionId;
        this.customerId = customerId;
        this.type = type;
        this.status = status;
        this.riskDecision = riskDecision;
        this.riskScore = riskScore;
        this.riskReasons = encodeReasons(riskReasons);
        this.createdAt = createdAt;
        this.updatedAt = createdAt;
        if (status == CaseStatus.AUTO_CLOSED) {
            this.resolvedAt = createdAt;
            this.resolutionDecision = RiskDecision.BLOCK;
        }
    }

    public void resolve(RiskDecision decision, String note, Instant now) {
        if (status != CaseStatus.OPEN) {
            throw new IllegalStateException("Only an open case can be resolved");
        }
        if (decision != RiskDecision.ALLOW && decision != RiskDecision.BLOCK) {
            throw new IllegalArgumentException("Resolution must be ALLOW or BLOCK");
        }
        this.status = CaseStatus.RESOLVED;
        this.resolutionDecision = decision;
        this.resolutionNote = note;
        this.resolvedAt = now;
        this.updatedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public UUID getTransactionId() {
        return transactionId;
    }

    public UUID getCustomerId() {
        return customerId;
    }

    public CaseType getType() {
        return type;
    }

    public CaseStatus getStatus() {
        return status;
    }

    public RiskDecision getRiskDecision() {
        return riskDecision;
    }

    public int getRiskScore() {
        return riskScore;
    }

    public List<RiskReason> getRiskReasons() {
        if (riskReasons == null || riskReasons.isBlank()) {
            return List.of();
        }
        return Arrays.stream(riskReasons.split(",")).map(RiskReason::valueOf).toList();
    }

    public RiskDecision getResolutionDecision() {
        return resolutionDecision;
    }

    public String getResolutionNote() {
        return resolutionNote;
    }

    public long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getResolvedAt() {
        return resolvedAt;
    }

    private static String encodeReasons(List<RiskReason> reasons) {
        return reasons == null ? "" : String.join(",", reasons.stream().map(Enum::name).toList());
    }
}
