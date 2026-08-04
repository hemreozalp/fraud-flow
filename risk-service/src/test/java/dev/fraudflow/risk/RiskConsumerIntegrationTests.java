package dev.fraudflow.risk;

import dev.fraudflow.contracts.Currency;
import dev.fraudflow.contracts.EventEnvelope;
import dev.fraudflow.contracts.EventKind;
import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.contracts.TransactionCreatedV1;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class RiskConsumerIntegrationTests {

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    KafkaConnectionDetails kafkaConnectionDetails;

    @Autowired
    StringRedisTemplate redisTemplate;

    @Autowired
    ObjectMapper objectMapper;

    KafkaConsumer<String, String> consumer;

    KafkaConsumer<String, String> dltConsumer;

    @BeforeEach
    void setUp() {
        redisTemplate.getRequiredConnectionFactory().getConnection().serverCommands().flushAll();
        consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", kafkaConnectionDetails.getConsumer().getBootstrapServers()),
                ConsumerConfig.GROUP_ID_CONFIG, "risk-output-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ));
        consumer.subscribe(List.of(EventTopic.RISK_DECISION_MADE.value()));
        dltConsumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                String.join(",", kafkaConnectionDetails.getConsumer().getBootstrapServers()),
                ConsumerConfig.GROUP_ID_CONFIG, "risk-dlt-test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        ));
        dltConsumer.subscribe(List.of(EventTopic.TRANSACTION_CREATED.value() + ".dlt"));
    }

    @AfterEach
    void tearDown() {
        consumer.close();
        dltConsumer.close();
    }

    @Test
    void consumesTransactionAndPublishesRiskDecision() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID transactionId = UUID.randomUUID();
        UUID correlationId = UUID.randomUUID();
        TransactionCreatedV1 payload = new TransactionCreatedV1(
                transactionId, customerId, 100_00, Currency.TRY,
                "pi-test", "ip-test", "device-test", "TR");
        EventEnvelope<TransactionCreatedV1> event = new EventEnvelope<>(
                UUID.randomUUID(), EventKind.TRANSACTION_CREATED.value(), 1,
                Instant.parse("2026-08-05T00:00:00Z"), correlationId, payload);

        kafkaTemplate.send(EventTopic.TRANSACTION_CREATED.value(), customerId.toString(),
                        objectMapper.writeValueAsString(event))
                .get(10, TimeUnit.SECONDS);

        ConsumerRecord<String, String> record = matchingRecord(customerId, transactionId);
        JsonNode result = objectMapper.readTree(record.value());
        assertThat(result.get("correlationId").asText()).isEqualTo(correlationId.toString());
        assertThat(result.get("payload").get("decision").asText()).isEqualTo("ALLOW");
        assertThat(result.get("payload").get("score").asInt()).isZero();
    }

    @Test
    void sendsUnsupportedEventVersionDirectlyToDlt() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        TransactionCreatedV1 payload = new TransactionCreatedV1(
                UUID.randomUUID(), customerId, 100_00, Currency.TRY,
                "pi-test", "ip-test", "device-test", "TR");
        EventEnvelope<TransactionCreatedV1> event = new EventEnvelope<>(
                eventId, EventKind.TRANSACTION_CREATED.value(), 2,
                Instant.now(), UUID.randomUUID(), payload);
        String json = objectMapper.writeValueAsString(event);

        kafkaTemplate.send(EventTopic.TRANSACTION_CREATED.value(), customerId.toString(), json)
                .get(10, TimeUnit.SECONDS);

        ConsumerRecord<String, String> record = matchingDltRecord(eventId);
        assertThat(record.key()).isEqualTo(customerId.toString());
        assertThat(record.value()).isEqualTo(json);
    }

    private ConsumerRecord<String, String> matchingRecord(UUID customerId, UUID transactionId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                JsonNode json = objectMapper.readTree(record.value());
                if (customerId.toString().equals(record.key())
                        && transactionId.toString().equals(
                        json.get("payload").get("transactionId").asText())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Matching risk decision event was not received");
    }

    private ConsumerRecord<String, String> matchingDltRecord(UUID eventId) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = dltConsumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                JsonNode json = objectMapper.readTree(record.value());
                if (eventId.toString().equals(json.get("eventId").asText())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Unsupported event did not reach the DLT");
    }
}
