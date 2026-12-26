package com.paymentengine.dlq;

import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.model.DlqEnvelope;
import com.paymentengine.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerAwareRecordRecoverer;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Moves a message to payment.dlq once a consumer has given up on it.
 *
 * If Kafka does not confirm the dead letter, this throws. The error handler then
 * retries the original message instead of moving past it, so nothing is lost.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterPublisher implements ConsumerAwareRecordRecoverer, RetryListener {

    /** Error code for PostgreSQL or Redis failures that a later attempt may not hit. */
    public static final String DB_ERROR = "DB_ERROR";

    private record Failures(long offset, Instant firstFailureAt, int attempts) {
    }

    private final KafkaTemplate<String, DlqEnvelope> kafkaTemplate;
    private final PaymentEngineProperties properties;

    /**
     * The message currently failing on each partition. Per thread because consumer groups
     * share this bean, and each consumer thread handles its own failures from start to finish.
     */
    private final ThreadLocal<Map<TopicPartition, Failures>> failing = ThreadLocal.withInitial(HashMap::new);

    /** Called after each failed attempt of a message that can be retried. */
    @Override
    public void failedDelivery(ConsumerRecord<?, ?> record, Exception e, int deliveryAttempt) {
        failing.get().compute(partitionOf(record), (partition, previous) ->
                previous != null && previous.offset() == record.offset()
                        ? new Failures(record.offset(), previous.firstFailureAt(), previous.attempts() + 1)
                        : new Failures(record.offset(), Instant.now(), 1));
    }

    /** Called when a message is out of attempts, or straight away if retrying cannot help. */
    @Override
    public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception e) {
        Failures failures = failing.get().get(partitionOf(record));
        if (failures == null || failures.offset() != record.offset()) {
            failures = new Failures(record.offset(), Instant.now(), 1);
        }

        DlqEnvelope envelope = DlqEnvelope.builder()
                .originalEvent(record.value() instanceof PaymentEvent event ? event : null)
                .rawMessage(rawMessage(e))
                .sourceTopic(record.topic())
                .sourcePartition(record.partition())
                .sourceOffset(record.offset())
                .failedConsumerGroup(consumer.groupMetadata().groupId())
                .errorCode(errorCode(e))
                .errorMessage(NestedExceptionUtils.getMostSpecificCause(e).toString())
                .retryCount(failures.attempts())
                .firstFailureAt(failures.firstFailureAt())
                .lastFailureAt(Instant.now())
                .build();
        send((String) record.key(), envelope);
        failing.get().remove(partitionOf(record));

        log.error("{} gave up on {}-{}@{} after {} attempt(s), moved to {}: {}",
                envelope.getFailedConsumerGroup(), record.topic(), record.partition(), record.offset(),
                envelope.getRetryCount(), properties.topics().paymentDlq(), envelope.getErrorCode());
    }

    private void send(String key, DlqEnvelope envelope) {
        try {
            kafkaTemplate.send(properties.topics().paymentDlq(), key, envelope).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while publishing a dead letter", e);
        } catch (ExecutionException e) {
            throw new KafkaException("Could not publish a dead letter", e.getCause());
        }
    }

    private static String errorCode(Exception e) {
        if (findCause(e, DeserializationException.class) != null) {
            return "DESERIALIZATION_ERROR";
        }
        if (findCause(e, DataIntegrityViolationException.class) != null) {
            return "DB_CONSTRAINT_VIOLATION";
        }
        // JPA reports a lost connection as a TransactionException.
        if (findCause(e, DataAccessException.class) != null || findCause(e, TransactionException.class) != null) {
            return DB_ERROR;
        }
        return "PROCESSING_ERROR";
    }

    private static String rawMessage(Exception e) {
        DeserializationException unreadable = findCause(e, DeserializationException.class);
        return unreadable == null || unreadable.getData() == null
                ? null : new String(unreadable.getData(), StandardCharsets.UTF_8);
    }

    private static <T extends Throwable> T findCause(Throwable e, Class<T> type) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }

    private static TopicPartition partitionOf(ConsumerRecord<?, ?> record) {
        return new TopicPartition(record.topic(), record.partition());
    }
}
