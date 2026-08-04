package dev.fraudflow.cases.infrastructure;

import dev.fraudflow.cases.application.CaseEventPublicationException;
import dev.fraudflow.cases.application.CaseEventPublisher;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.ReviewResolvedV1;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.TimeUnit;

@Component
public class KafkaCaseEventPublisher implements CaseEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaCaseEventPublisher(KafkaTemplate<String, String> kafkaTemplate,
                                   ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publish(EventEnvelope<ReviewResolvedV1> event) {
        try {
            kafkaTemplate.send(EventTopic.REVIEW_RESOLVED.value(),
                            event.payload().customerId().toString(),
                            objectMapper.writeValueAsString(event))
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new CaseEventPublicationException("Review resolution publication was interrupted", exception);
        } catch (Exception exception) {
            throw new CaseEventPublicationException("Review resolution could not be published", exception);
        }
    }
}
