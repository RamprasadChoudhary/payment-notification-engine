package com.paymentengine.config;

import com.paymentengine.dlq.DeadLetterPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
public class KafkaConsumerConfig {

    // Must stay below Kafka's max.poll.interval.ms (5 minutes), or the consumer is evicted while waiting.
    private static final long MAX_RETRY_INTERVAL_MS = 60_000;

    /**
     * Applies to every consumer group. A failed message is retried in place, so later events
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
}
