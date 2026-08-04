package dev.fraudflow.risk.application;

import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.RiskReason;
import dev.fraudflow.contracts.TransactionCreatedV1;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;

@Service
public class RiskEngine {

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<String> evaluationScript;

    public RiskEngine(StringRedisTemplate redisTemplate,
                      DefaultRedisScript<String> evaluationScript) {
        this.redisTemplate = redisTemplate;
        this.evaluationScript = evaluationScript;
    }

    public RiskEvaluation evaluate(TransactionCreatedV1 transaction, Instant occurredAt) {
        String hashTag = "{" + transaction.customerId() + "}";
        List<String> keys = List.of(
                "risk:" + hashTag + ":transactions",
                "risk:" + hashTag + ":amounts",
                "risk:" + hashTag + ":devices",
                "risk:" + hashTag + ":profile",
                "risk:" + hashTag + ":results",
                "risk:" + hashTag + ":block"
        );
        String encoded = redisTemplate.execute(
                evaluationScript,
                keys,
                transaction.transactionId().toString(),
                Long.toString(occurredAt.toEpochMilli()),
                Long.toString(transaction.amountMinor()),
                transaction.deviceId(),
                transaction.countryCode()
        );
        if (encoded == null) {
            throw new IllegalStateException("Risk evaluation script returned no result");
        }
        return decode(encoded);
    }

    private static RiskEvaluation decode(String encoded) {
        String[] fields = encoded.split("\\|", -1);
        if (fields.length != 3) {
            throw new IllegalStateException("Invalid risk evaluation result");
        }
        List<RiskReason> reasons = fields[2].isBlank()
                ? List.of()
                : Arrays.stream(fields[2].split(","))
                .map(RiskReason::valueOf)
                .toList();
        return new RiskEvaluation(
                RiskDecision.valueOf(fields[0]), Integer.parseInt(fields[1]), reasons);
    }
}
