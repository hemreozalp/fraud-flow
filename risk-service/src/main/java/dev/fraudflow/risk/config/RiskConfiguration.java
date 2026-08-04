package dev.fraudflow.risk.config;

import dev.fraudflow.contracts.EventTopic;
import dev.fraudflow.risk.application.UnsupportedEventException;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultAfterRollbackProcessor;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.transaction.KafkaTransactionManager;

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

    @Bean
    NewTopic transactionCreatedDltTopic() {
        return TopicBuilder.name(EventTopic.TRANSACTION_CREATED.value() + ".dlt")
                .partitions(3).replicas(1).build();
    }

    @Bean
    KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    @Bean
    DefaultAfterRollbackProcessor<String, String> afterRollbackProcessor(
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry meterRegistry) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> {
                    meterRegistry.counter("fraudflow.kafka.dlt", "topic", record.topic()).increment();
                    return new TopicPartition(record.topic() + ".dlt", record.partition());
                });
        DefaultAfterRollbackProcessor<String, String> processor = new DefaultAfterRollbackProcessor<>(
                recoverer, new SequenceBackOff(1000, 5000, 30000), kafkaTemplate, true);
        processor.addNotRetryableExceptions(
                IllegalArgumentException.class, UnsupportedEventException.class);
        return processor;
    }

    @Bean(name = "kafkaListenerContainerFactory")
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTransactionManager<String, String> transactionManager,
            DefaultAfterRollbackProcessor<String, String> afterRollbackProcessor) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setKafkaAwareTransactionManager(transactionManager);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setAfterRollbackProcessor(afterRollbackProcessor);
        return factory;
    }

    private static NewTopic topic(EventTopic eventTopic) {
        return TopicBuilder.name(eventTopic.value()).partitions(3).replicas(1).build();
    }
}
