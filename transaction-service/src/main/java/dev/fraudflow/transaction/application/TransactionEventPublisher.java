package dev.fraudflow.transaction.application;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
import dev.fraudflow.contracts.TransactionCreatedV1;

public interface TransactionEventPublisher {
    void publish(EventEnvelope<TransactionCreatedV1> event);

    void publishRiskTimeout(EventEnvelope<RiskEvaluationTimedOutV1> event);
}
