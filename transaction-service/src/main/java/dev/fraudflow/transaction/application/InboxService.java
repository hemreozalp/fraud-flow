package dev.fraudflow.transaction.application;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Clock;
import java.util.UUID;

@Component
public class InboxService {

    private final JdbcTemplate jdbcTemplate;
    private final Clock clock;

    public InboxService(JdbcTemplate jdbcTemplate, Clock clock) {
        this.jdbcTemplate = jdbcTemplate;
        this.clock = clock;
    }

    public boolean claim(UUID eventId, String eventType) {
        return jdbcTemplate.update("""
                INSERT INTO consumed_events(event_id, event_type, consumed_at)
                VALUES (?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """, eventId, eventType, Timestamp.from(clock.instant())) == 1;
    }
}
