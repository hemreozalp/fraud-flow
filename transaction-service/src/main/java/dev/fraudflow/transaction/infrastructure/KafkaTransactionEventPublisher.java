package dev.fraudflow.transaction.infrastructure;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.transaction.application.EventPublicationException;
import dev.fraudflow.transaction.application.TransactionEventPublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.TimeUnit;

@Component
public class KafkaTransactionEventPublisher implements TransactionEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaTransactionEventPublisher(KafkaTemplate<String, String> kafkaTemplate,
                                          ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publish(EventEnvelope<TransactionCreatedV1> event) {
        send(EventTopic.TRANSACTION_CREATED, event.payload().customerId().toString(), event);
    }

    @Override
    public void publishRiskTimeout(EventEnvelope<RiskEvaluationTimedOutV1> event) {
        send(EventTopic.RISK_EVALUATION_TIMED_OUT, event.payload().customerId().toString(), event);
    }

    private void send(EventTopic topic, String key, EventEnvelope<?> event) {
        try {
            kafkaTemplate.send(topic.value(), key, objectMapper.writeValueAsString(event))
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new EventPublicationException("Transaction event could not be published", exception);
        } catch (Exception exception) {
            throw new EventPublicationException("Transaction event could not be published", exception);
        }
    }
}
