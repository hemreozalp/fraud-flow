package dev.fraudflow.risk;

import dev.fraudflow.contracts.Currency;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;
import dev.fraudflow.contracts.TransactionCreatedV1;
import dev.fraudflow.risk.application.RiskEngine;
import dev.fraudflow.risk.application.RiskEvaluation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class RiskEngineIntegrationTests {

    private static final Instant BASE_TIME = Instant.parse("2026-08-05T00:00:00Z");

    @Autowired
    RiskEngine riskEngine;

    @Autowired
    StringRedisTemplate redisTemplate;

    @BeforeEach
    void clearRedis() {
        redisTemplate.getRequiredConnectionFactory().getConnection().serverCommands().flushAll();
    }

    @Test
    void allowsANormalTransactionAndKeepsDuplicateResultStable() {
        TransactionCreatedV1 transaction = transaction(UUID.randomUUID(), UUID.randomUUID(), 25_00,
                "device-a", "TR");

        RiskEvaluation first = riskEngine.evaluate(transaction, BASE_TIME);
        RiskEvaluation duplicate = riskEngine.evaluate(transaction, BASE_TIME.plusSeconds(30));

        assertThat(first.decision()).isEqualTo(RiskDecision.ALLOW);
        assertThat(first.score()).isZero();
        assertThat(duplicate).isEqualTo(first);
    }

    @Test
    void reviewsAHighValueTransactionFromANewDevice() {
        RiskEvaluation result = riskEngine.evaluate(
                transaction(UUID.randomUUID(), UUID.randomUUID(), 1_000_000, "device-new", "TR"),
                BASE_TIME);

        assertThat(result.decision()).isEqualTo(RiskDecision.REVIEW);
        assertThat(result.score()).isEqualTo(50);
        assertThat(result.reasons()).containsExactly(
                RiskReason.HIGH_VALUE_TRANSACTION,
                RiskReason.NEW_DEVICE_HIGH_VALUE);
    }

    @Test
    void blocksAndAppliesTheTemporaryBlock() {
        UUID customerId = UUID.randomUUID();
        RiskEvaluation initial = riskEngine.evaluate(
                transaction(UUID.randomUUID(), customerId, 2_000_000, "device-a", "TR"), BASE_TIME);
        RiskEvaluation blocked = riskEngine.evaluate(
                transaction(UUID.randomUUID(), customerId, 100_00, "device-a", "TR"),
                BASE_TIME.plusSeconds(10));

        assertThat(initial.decision()).isEqualTo(RiskDecision.BLOCK);
        assertThat(initial.score()).isEqualTo(85);
        assertThat(blocked.decision()).isEqualTo(RiskDecision.BLOCK);
        assertThat(blocked.score()).isEqualTo(100);
        assertThat(blocked.reasons()).containsExactly(RiskReason.TEMPORARY_BLOCK);
    }

    @Test
    void reviewsTheFifthTransactionInsideTwoMinutes() {
        UUID customerId = UUID.randomUUID();
        RiskEvaluation result = null;
        for (int index = 0; index < 5; index++) {
            result = riskEngine.evaluate(
                    transaction(UUID.randomUUID(), customerId, 100_00, "device-a", "TR"),
                    BASE_TIME.plusSeconds(index * 10L));
        }

        assertThat(result).isNotNull();
        assertThat(result.decision()).isEqualTo(RiskDecision.REVIEW);
        assertThat(result.score()).isEqualTo(45);
        assertThat(result.reasons()).containsExactly(RiskReason.VELOCITY_2_MINUTES);
    }

    @Test
    void detectsCountryChangeAndUsesThirtyDayDeviceHistory() {
        UUID customerId = UUID.randomUUID();
        riskEngine.evaluate(
                transaction(UUID.randomUUID(), customerId, 100_00, "known-device", "TR"),
                BASE_TIME.minus(29, ChronoUnit.DAYS));
        riskEngine.evaluate(
                transaction(UUID.randomUUID(), customerId, 100_00, "known-device", "TR"),
                BASE_TIME.minus(10, ChronoUnit.MINUTES));

        RiskEvaluation knownDevice = riskEngine.evaluate(
                transaction(UUID.randomUUID(), customerId, 500_000, "known-device", "US"), BASE_TIME);
        RiskEvaluation expiredDevice = riskEngine.evaluate(
                transaction(UUID.randomUUID(), UUID.randomUUID(), 500_000, "old-device", "TR"),
                BASE_TIME.minus(31, ChronoUnit.DAYS));
        UUID expiredCustomer = UUID.randomUUID();
        riskEngine.evaluate(
                transaction(UUID.randomUUID(), expiredCustomer, 100_00, "old-device", "TR"),
                BASE_TIME.minus(31, ChronoUnit.DAYS));
        RiskEvaluation newAgain = riskEngine.evaluate(
                transaction(UUID.randomUUID(), expiredCustomer, 500_000, "old-device", "TR"), BASE_TIME);

        assertThat(knownDevice.score()).isEqualTo(30);
        assertThat(knownDevice.reasons()).containsExactly(RiskReason.COUNTRY_CHANGE_30_MINUTES);
        assertThat(expiredDevice.score()).isEqualTo(25);
        assertThat(newAgain.score()).isEqualTo(25);
        assertThat(newAgain.reasons()).containsExactly(RiskReason.NEW_DEVICE_HIGH_VALUE);
    }

    private static TransactionCreatedV1 transaction(UUID transactionId, UUID customerId,
                                                     long amountMinor, String deviceId,
                                                     String countryCode) {
        return new TransactionCreatedV1(
                transactionId, customerId, amountMinor, Currency.TRY,
                "pi-test", "ip-test", deviceId, countryCode);
    }
}
