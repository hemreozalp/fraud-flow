package dev.fraudflow.risk.config;

import dev.fraudflow.contracts.EventTopic;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
public class RiskConfiguration {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    DefaultRedisScript<String> riskEvaluationScript() {
        DefaultRedisScript<String> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/evaluate-risk.lua"));
        script.setResultType(String.class);
        return script;
    }

    @Bean
    NewTopic transactionCreatedTopic() {
        return topic(EventTopic.TRANSACTION_CREATED);
    }

    @Bean
    NewTopic riskDecisionTopic() {
        return topic(EventTopic.RISK_DECISION_MADE);
    }

    private static NewTopic topic(EventTopic eventTopic) {
        return TopicBuilder.name(eventTopic.value()).partitions(3).replicas(1).build();
    }
}
