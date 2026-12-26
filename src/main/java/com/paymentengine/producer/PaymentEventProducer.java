package com.paymentengine.producer;

import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventProducer {

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final PaymentEngineProperties properties;

    /**
     * Publishes the event and waits until Kafka confirms it is stored, so callers
     * never report success for an event that was lost. The wait is bounded by
     * max.block.ms and delivery.timeout.ms in application.yml.
     *
     * @throws PaymentPublishException if Kafka does not confirm the event
     */
    public void publish(PaymentEvent event) {
        try {
            // paymentId is the partition key: it keeps each payment's events in order.
            SendResult<String, PaymentEvent> result = kafkaTemplate
                    .send(properties.topics().paymentEvents(), event.getPaymentId(), event)
                    .get();
            log.info("Published {} for {} to partition {} at offset {}",
                    event.getEventType(), event.getPaymentId(),
                    result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failure(event, e);
        } catch (ExecutionException e) {
            throw failure(event, e.getCause());
        } catch (KafkaException e) {
            throw failure(event, e);
        }
    }

    private static PaymentPublishException failure(PaymentEvent event, Throwable cause) {
        return new PaymentPublishException(
                "Could not publish " + event.getEventType() + " for " + event.getPaymentId(), cause);
    }
}
