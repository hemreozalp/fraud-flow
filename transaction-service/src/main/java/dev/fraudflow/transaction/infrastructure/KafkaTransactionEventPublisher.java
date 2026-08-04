package dev.fraudflow.transaction.infrastructure;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.transaction.application.EventPublicationException;
import dev.fraudflow.transaction.application.TransactionEventPublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class KafkaTransactionEventPublisher implements TransactionEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaTransactionEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void publish(EventEnvelope<TransactionCreatedV1> event) {
        try {
            kafkaTemplate.send(EventTopic.TRANSACTION_CREATED.value(),
                            event.payload().customerId().toString(), event)
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new EventPublicationException("Transaction event could not be published", exception);
        } catch (Exception exception) {
            throw new EventPublicationException("Transaction event could not be published", exception);
        }
    }
}
