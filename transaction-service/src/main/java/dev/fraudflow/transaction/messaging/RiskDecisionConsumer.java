package dev.fraudflow.transaction.messaging;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.transaction.application.TransactionService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@Component
public class RiskDecisionConsumer {

    private static final TypeReference<EventEnvelope<RiskDecisionMadeV1>> EVENT_TYPE =
            new TypeReference<>() {
            };

    private final ObjectMapper objectMapper;
    private final TransactionService transactionService;

    public RiskDecisionConsumer(ObjectMapper objectMapper, TransactionService transactionService) {
        this.objectMapper = objectMapper;
        this.transactionService = transactionService;
    }

    @KafkaListener(topics = "payments.risk-decision-made.v1")
    public void consume(String json, @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        EventEnvelope<RiskDecisionMadeV1> event = objectMapper.readValue(json, EVENT_TYPE);
        KafkaCorrelation.run(event.correlationId(), () -> {
            if (event.eventVersion() != 1
                    || !EventKind.RISK_DECISION_MADE.value().equals(event.eventType())) {
                throw new IllegalArgumentException("Unsupported risk decision event type or version");
            }
            if (event.payload() == null || !event.payload().customerId().toString().equals(key)) {
                throw new IllegalArgumentException("Kafka key must match event customerId");
            }
            transactionService.applyRiskDecision(event);
        });
    }
}
