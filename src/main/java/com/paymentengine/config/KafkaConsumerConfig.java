package com.paymentengine.config;

import com.paymentengine.dlq.DeadLetterPublisher;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.ExponentialBackOff;

@Slf4j
@Configuration
public class KafkaConsumerConfig {

    // Must stay below Kafka's max.poll.interval.ms (5 minutes), or the consumer is evicted while waiting.
    private static final long MAX_RETRY_INTERVAL_MS = 60_000;

    /**
     * Applies to every consumer group except reconciliation-cg. A failed message is retried in place, so later events
     * for the same payment wait for it, then moved to payment.dlq. Messages that can never
     * succeed (unreadable or missing required data) go there without retries.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(PaymentEngineProperties properties, DeadLetterPublisher deadLetters) {
        PaymentEngineProperties.Retry retry = properties.retry();
        // The first attempt is not a retry.
        var backOff = new ExponentialBackOffWithMaxRetries(retry.maxAttempts() - 1);
        backOff.setInitialInterval(retry.initialIntervalMs());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(MAX_RETRY_INTERVAL_MS);

        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetters, backOff);
        handler.setRetryListeners(deadLetters);
        handler.addNotRetryableExceptions(DataIntegrityViolationException.class);
        return handler;
    }

    /**
     * For reconciliation-cg. It must never send its own failures to payment.dlq, because it would
     * read them back in an endless loop. It waits for the database instead, for as long as needed.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> reconciliationContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            PaymentEngineProperties properties) {
        var backOff = new ExponentialBackOff(properties.retry().initialIntervalMs(), properties.retry().multiplier());
        backOff.setMaxInterval(MAX_RETRY_INTERVAL_MS);

        // Not a bean: Spring Boot only applies kafkaErrorHandler to the other consumers if it is the only one.
        DefaultErrorHandler handler = new DefaultErrorHandler(
                (record, e) -> log.error("Skipped invalid dead letter at {}-{}@{}",
                        record.topic(), record.partition(), record.offset(), e),
                backOff);
        handler.addNotRetryableExceptions(DataIntegrityViolationException.class);

        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.setCommonErrorHandler(handler);
        return factory;
    }
}
