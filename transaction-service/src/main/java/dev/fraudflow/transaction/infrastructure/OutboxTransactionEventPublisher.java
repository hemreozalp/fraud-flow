package dev.fraudflow.transaction.infrastructure;

import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.RiskEvaluationTimedOutV1;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.transaction.application.TransactionEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.sql.Timestamp;

@Component
public class OutboxTransactionEventPublisher implements TransactionEventPublisher {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public OutboxTransactionEventPublisher(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publish(EventEnvelope<TransactionCreatedV1> event) {
        store(EventTopic.TRANSACTION_CREATED, event.payload().transactionId(),
                event.payload().customerId().toString(), event);
    }

    @Override
    public void publishRiskTimeout(EventEnvelope<RiskEvaluationTimedOutV1> event) {
        store(EventTopic.RISK_EVALUATION_TIMED_OUT, event.payload().transactionId(),
                event.payload().customerId().toString(), event);
    }

    private void store(EventTopic topic, java.util.UUID aggregateId, String eventKey,
                       EventEnvelope<?> event) {
        jdbcTemplate.update("""
                INSERT INTO outbox_events
                    (id, aggregate_id, topic, event_key, payload, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """, event.eventId(), aggregateId, topic.value(), eventKey,
                objectMapper.writeValueAsString(event), Timestamp.from(event.occurredAt()));
    }
}
