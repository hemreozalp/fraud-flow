package dev.fraudflow.cases.infrastructure;

import dev.fraudflow.cases.application.CaseEventPublisher;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.ReviewResolvedV1;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.sql.Timestamp;

@Component
public class OutboxCaseEventPublisher implements CaseEventPublisher {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public OutboxCaseEventPublisher(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publish(EventEnvelope<ReviewResolvedV1> event) {
        jdbcTemplate.update("""
                INSERT INTO outbox_events
                    (id, aggregate_id, topic, event_key, payload, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """, event.eventId(), event.payload().caseId(), EventTopic.REVIEW_RESOLVED.value(),
                event.payload().customerId().toString(), objectMapper.writeValueAsString(event),
                Timestamp.from(event.occurredAt()));
    }
}
