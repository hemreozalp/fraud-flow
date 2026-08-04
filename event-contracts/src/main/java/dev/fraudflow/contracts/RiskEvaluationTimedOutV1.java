package dev.fraudflow.contracts;

import java.util.UUID;

public record RiskEvaluationTimedOutV1(
        UUID transactionId,
        UUID customerId
) {
}
