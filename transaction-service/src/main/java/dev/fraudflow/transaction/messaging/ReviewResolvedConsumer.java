package dev.fraudflow.transaction.messaging;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.ReviewResolvedV1;
import dev.fraudflow.transaction.application.TransactionService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@Component
public class ReviewResolvedConsumer {

    private static final TypeReference<EventEnvelope<ReviewResolvedV1>> EVENT_TYPE =
            new TypeReference<>() {
            };

    private final ObjectMapper objectMapper;
    private final TransactionService transactionService;

    public ReviewResolvedConsumer(ObjectMapper objectMapper, TransactionService transactionService) {
        this.objectMapper = objectMapper;
        this.transactionService = transactionService;
    }

    @KafkaListener(topics = "payments.review-resolved.v1")
    public void consume(String json, @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        EventEnvelope<ReviewResolvedV1> event = objectMapper.readValue(json, EVENT_TYPE);
        KafkaCorrelation.run(event.correlationId(), () -> {
            if (event.eventVersion() != 1
                    || !EventKind.REVIEW_RESOLVED.value().equals(event.eventType())) {
                throw new IllegalArgumentException("Unsupported review resolution event type or version");
            }
            if (event.payload() == null || !event.payload().customerId().toString().equals(key)) {
                throw new IllegalArgumentException("Kafka key must match event customerId");
            }
            transactionService.applyReviewResolution(event);
        });
    }
}
