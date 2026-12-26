package com.paymentengine.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Slf4j
@Configuration
public class KafkaConsumerConfig {

    // Must stay below Kafka's max.poll.interval.ms (5 minutes), or the consumer is evicted while waiting.
    private static final long MAX_RETRY_INTERVAL_MS = 60_000;

    /**
     * Until payment.dlq is in place, there is nowhere to park a failed event:
     *  - Failures that may clear up (e.g. database down) are retried until they succeed.
     *    This holds up the partition, but no event is lost.
     *  - Messages that can never succeed (unreadable or missing required data) are logged
     *    with their position in Kafka and skipped, so they don't block the partition forever.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(PaymentEngineProperties properties) {
        ExponentialBackOff backOff = new ExponentialBackOff(
                properties.retry().initialIntervalMs(), properties.retry().multiplier());
        backOff.setMaxInterval(MAX_RETRY_INTERVAL_MS);

        DefaultErrorHandler handler = new DefaultErrorHandler(
                (record, e) -> log.error("Skipped unprocessable message at {}-{}@{}",
                        record.topic(), record.partition(), record.offset(), e),
                backOff);
        handler.addNotRetryableExceptions(DataIntegrityViolationException.class);
        return handler;
    }
}
