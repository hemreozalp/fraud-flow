package dev.fraudflow.contracts;

public enum EventKind {
    TRANSACTION_CREATED("TransactionCreated"),
    RISK_DECISION_MADE("RiskDecisionMade"),
    RISK_EVALUATION_TIMED_OUT("RiskEvaluationTimedOut"),
    REVIEW_RESOLVED("ReviewResolved");

    private final String value;

    EventKind(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }
}
