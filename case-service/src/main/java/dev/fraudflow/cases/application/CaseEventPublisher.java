package dev.fraudflow.cases.application;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.ReviewResolvedV1;

public interface CaseEventPublisher {
    void publish(EventEnvelope<ReviewResolvedV1> event);
}
