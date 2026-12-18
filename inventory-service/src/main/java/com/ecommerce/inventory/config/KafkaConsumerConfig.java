package com.ecommerce.inventory.config;

import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.Map;

/**
 * Kafka Configuration for Non-Blocking @RetryableTopic + Manual Immediate Ack.
 * Uses String payloads so valid JSON events, retry topics, and malformed JSON poison pills
 * all route cleanly to @DltHandler without recursive deserialization crashes.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.listener.concurrency:1}")
    private int concurrency;

    @Bean(name = "retryableTopicKafkaTemplate")
    public KafkaTemplate<String, String> retryableTopicKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> props = kafkaProperties.buildProducerProperties(null);
        DefaultKafkaProducerFactory<String, String> pf =
                new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new StringSerializer());
        return new KafkaTemplate<>(pf);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
