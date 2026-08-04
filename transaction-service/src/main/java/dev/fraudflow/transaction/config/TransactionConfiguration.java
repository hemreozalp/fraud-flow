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
        return TopicBuilder.name(EventTopic.TRANSACTION_CREATED.value())
                .partitions(3)
                .replicas(1)
                .build();
    }
}
