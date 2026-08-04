package dev.fraudflow.risk.application;

import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;

import java.util.List;

public record RiskEvaluation(RiskDecision decision, int score, List<RiskReason> reasons) {
}
