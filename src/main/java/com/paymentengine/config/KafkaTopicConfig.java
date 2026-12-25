package com.paymentengine.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creates the topics at startup if they don't exist yet.
 * The replica count is left to the broker default, so it follows each environment.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic paymentEventsTopic(PaymentEngineProperties properties) {
        return TopicBuilder.name(properties.topics().paymentEvents())
                .partitions(properties.partitions().paymentEvents())
                .build();
    }

    @Bean
    NewTopic paymentDlqTopic(PaymentEngineProperties properties) {
        return TopicBuilder.name(properties.topics().paymentDlq())
                .partitions(properties.partitions().paymentDlq())
                .build();
    }
}
