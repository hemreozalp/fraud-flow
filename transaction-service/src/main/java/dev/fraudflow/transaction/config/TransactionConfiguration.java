package dev.fraudflow.transaction.config;

import dev.fraudflow.contracts.EventTopic;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
public class TransactionConfiguration {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    NewTopic transactionCreatedTopic() {
        return topic(EventTopic.TRANSACTION_CREATED);
    }

    @Bean
    NewTopic riskDecisionTopic() {
        return topic(EventTopic.RISK_DECISION_MADE);
    }

    @Bean
    NewTopic reviewResolvedTopic() {
        return topic(EventTopic.REVIEW_RESOLVED);
    }

    private static NewTopic topic(EventTopic topic) {
        return TopicBuilder.name(topic.value())
                .partitions(3)
                .replicas(1)
                .build();
    }
}
