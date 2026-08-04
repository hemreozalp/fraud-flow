package dev.fraudflow.contracts;

import java.util.UUID;

public record ReviewResolvedV1(
        UUID caseId,
        UUID transactionId,
        UUID customerId,
        RiskDecision decision
) {
}
