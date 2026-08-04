package dev.fraudflow.risk.messaging;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.RiskDecisionMadeV1;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.risk.application.RiskEngine;
import dev.fraudflow.risk.application.RiskEvaluation;
import dev.fraudflow.risk.application.UnsupportedEventException;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class TransactionCreatedConsumer {

    private static final TypeReference<EventEnvelope<TransactionCreatedV1>> EVENT_TYPE =
            new TypeReference<>() {
            };

    private final ObjectMapper objectMapper;
    private final RiskEngine riskEngine;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Clock clock;
    private final MeterRegistry meterRegistry;

    public TransactionCreatedConsumer(ObjectMapper objectMapper,
                                      RiskEngine riskEngine,
                                      KafkaTemplate<String, String> kafkaTemplate,
                                      Clock clock,
                                      MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.riskEngine = riskEngine;
        this.kafkaTemplate = kafkaTemplate;
        this.clock = clock;
        this.meterRegistry = meterRegistry;
    }

    @KafkaListener(topics = "payments.transaction-created.v1")
    public void consume(String json, @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        EventEnvelope<TransactionCreatedV1> event = objectMapper.readValue(json, EVENT_TYPE);
        KafkaCorrelation.run(event.correlationId(), () -> process(event, key));
    }

    private void process(EventEnvelope<TransactionCreatedV1> event, String key) {
        validate(event, key);

        RiskEvaluation evaluation = riskEngine.evaluate(event.payload(), event.occurredAt());
        meterRegistry.counter("fraudflow.risk.decisions", "decision",
                evaluation.decision().name()).increment();
        RiskDecisionMadeV1 payload = new RiskDecisionMadeV1(
                event.payload().transactionId(),
                event.payload().customerId(),
                evaluation.decision(),
                evaluation.score(),
                evaluation.reasons()
        );
        EventEnvelope<RiskDecisionMadeV1> decisionEvent = new EventEnvelope<>(
                UUID.randomUUID(),
                EventKind.RISK_DECISION_MADE.value(),
                1,
                clock.instant(),
                event.correlationId(),
                payload
        );
        try {
            kafkaTemplate.send(EventTopic.RISK_DECISION_MADE.value(), key,
                            objectMapper.writeValueAsString(decisionEvent))
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Risk decision publication was interrupted", exception);
        } catch (Exception exception) {
            throw new IllegalStateException("Risk decision could not be published", exception);
        }
    }

    private static void validate(EventEnvelope<TransactionCreatedV1> event, String key) {
        if (event.eventVersion() != 1
                || !EventKind.TRANSACTION_CREATED.value().equals(event.eventType())) {
            throw new UnsupportedEventException("Unsupported transaction event type or version");
        }
        if (event.payload() == null || event.payload().customerId() == null
                || !event.payload().customerId().toString().equals(key)) {
            throw new IllegalArgumentException("Kafka key must match event customerId");
        }
    }
}
