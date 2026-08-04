package dev.fraudflow.cases.api;

import dev.fraudflow.contracts.RiskDecision;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record ResolveCaseRequest(
        @NotNull RiskDecision decision,
        @Size(max = 1000) String note
) {
}
