package dev.fraudflow.contracts;

public enum EventTopic {
    TRANSACTION_CREATED("payments.transaction-created.v1"),
    RISK_DECISION_MADE("payments.risk-decision-made.v1"),
    RISK_EVALUATION_TIMED_OUT("payments.risk-evaluation-timed-out.v1"),
    REVIEW_RESOLVED("payments.review-resolved.v1");

    private final String value;

    EventTopic(String value) {
        this.value = value;
    }

    public String value() {
        return value;
    }
}
