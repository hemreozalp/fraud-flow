package dev.fraudflow.transaction.infrastructure;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.sql.Timestamp;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final int BATCH_SIZE = 100;

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;
    private final Counter publishedCounter;

    public OutboxPublisher(JdbcTemplate jdbcTemplate,
                           KafkaTemplate<String, String> kafkaTemplate,
                           PlatformTransactionManager transactionManager,
                           Clock clock,
                           MeterRegistry meterRegistry) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.clock = clock;
        this.publishedCounter = meterRegistry.counter("fraudflow.outbox.published");
        Gauge.builder("fraudflow.outbox.backlog", this, OutboxPublisher::backlog)
                .description("Unpublished transaction outbox events")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${fraudflow.outbox.publish-delay-ms:250}")
    public int publishBatch() {
        Integer published = transactionTemplate.execute(status -> publishLockedBatch());
        return published == null ? 0 : published;
    }

    @Scheduled(cron = "${fraudflow.outbox.cleanup-cron:0 0 2 * * *}")
    public int cleanPublished() {
        return jdbcTemplate.update("""
                DELETE FROM outbox_events
                WHERE id IN (
                    SELECT id FROM outbox_events
                    WHERE published_at < ?
                    ORDER BY published_at
                    LIMIT 1000
                )
                """, Timestamp.from(clock.instant().minus(Duration.ofDays(7))));
    }

    public double backlog() {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL", Long.class);
        return count == null ? 0 : count.doubleValue();
    }

    private int publishLockedBatch() {
        List<OutboxRecord> records = jdbcTemplate.query("""
                SELECT id, topic, event_key, payload
                FROM outbox_events
                WHERE published_at IS NULL
                ORDER BY created_at
                FOR UPDATE SKIP LOCKED
                LIMIT ?
                """, (resultSet, rowNumber) -> new OutboxRecord(
                resultSet.getObject("id", UUID.class),
                resultSet.getString("topic"),
                resultSet.getString("event_key"),
                resultSet.getString("payload")), BATCH_SIZE);
        for (OutboxRecord record : records) {
            send(record);
            jdbcTemplate.update("""
                    UPDATE outbox_events
                    SET published_at = ?, attempts = attempts + 1
                    WHERE id = ?
                    """, Timestamp.from(clock.instant()), record.id());
            publishedCounter.increment();
        }
        return records.size();
    }

    private void send(OutboxRecord record) {
        try {
            kafkaTemplate.send(record.topic(), record.eventKey(), record.payload())
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Outbox publication was interrupted", exception);
        } catch (Exception exception) {
            throw new IllegalStateException("Outbox event could not be published", exception);
        }
    }

    private record OutboxRecord(UUID id, String topic, String eventKey, String payload) {
    }
}
