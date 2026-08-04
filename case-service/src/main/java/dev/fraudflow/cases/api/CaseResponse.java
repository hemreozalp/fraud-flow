package dev.fraudflow.cases.api;

import dev.fraudflow.contracts.CaseStatus;
import dev.fraudflow.contracts.CaseType;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record CaseResponse(
        UUID id,
        UUID transactionId,
        UUID customerId,
        CaseType type,
        CaseStatus status,
        RiskDecision riskDecision,
        int riskScore,
        List<RiskReason> riskReasons,
        RiskDecision resolutionDecision,
        String resolutionNote,
        Instant createdAt,
        Instant updatedAt,
        Instant resolvedAt,
        long version
) {
}
