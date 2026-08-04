package dev.fraudflow.transaction.config;

import dev.fraudflow.contracts.EventTopic;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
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

    @Bean
    NewTopic riskTimeoutTopic() {
        return topic(EventTopic.RISK_EVALUATION_TIMED_OUT);
    }

    @Bean
    NewTopic riskDecisionDltTopic() {
        return dltTopic(EventTopic.RISK_DECISION_MADE);
    }

    @Bean
    NewTopic reviewResolvedDltTopic() {
        return dltTopic(EventTopic.REVIEW_RESOLVED);
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate,
                                          MeterRegistry meterRegistry) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> {
                    meterRegistry.counter("fraudflow.kafka.dlt", "topic", record.topic()).increment();
                    return new TopicPartition(record.topic() + ".dlt", record.partition());
                });
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer, new SequenceBackOff(1000, 5000, 30000));
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        return errorHandler;
    }

    @Bean(name = "kafkaListenerContainerFactory")
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }

    private static NewTopic topic(EventTopic topic) {
        return TopicBuilder.name(topic.value())
                .partitions(3)
                .replicas(1)
                .build();
    }

    private static NewTopic dltTopic(EventTopic topic) {
        return TopicBuilder.name(topic.value() + ".dlt").partitions(3).replicas(1).build();
    }
}
