package dev.fraudflow.contracts;

import java.util.List;
import java.util.UUID;

public record RiskDecisionMadeV1(
        UUID transactionId,
        UUID customerId,
        RiskDecision decision,
        int score,
        List<RiskReason> reasons
) {
}
