package dev.fraudflow.transaction.infrastructure;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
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
        try {
            kafkaTemplate.send(EventTopic.TRANSACTION_CREATED.value(),
                            event.payload().customerId().toString(), objectMapper.writeValueAsString(event))
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new EventPublicationException("Transaction event could not be published", exception);
        } catch (Exception exception) {
            throw new EventPublicationException("Transaction event could not be published", exception);
        }
    }
}
