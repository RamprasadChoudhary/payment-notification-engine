package com.paymentengine.websocket;

import com.paymentengine.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * websocket-cg: passes every payment event on to connected clients.
 *
 * Starts from new events only, because nobody is waiting for old ones. A redelivered event is
 * passed on again; clients can recognise it by its eventId.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentUpdateConsumer {

    public static final String GROUP_ID = "websocket-cg";

    private final PaymentUpdateChannel channel;

    @KafkaListener(
            groupId = GROUP_ID,
            topics = "${payment-engine.topics.payment-events}",
            properties = "auto.offset.reset=latest")
    void onPaymentEvent(PaymentEvent event) {
        // ledger-cg already moves incomplete events to payment.dlq.
        if (event.getPaymentId() == null || event.getEventType() == null) {
            return;
        }
        try {
            channel.publish(PaymentUpdate.from(event));
        } catch (DataAccessException e) {
            // Not retried or moved to payment.dlq: a late live update is of no use to anyone,
            // and the client gets the event from the ledger when it reconnects.
            log.warn("Live update {} was not sent", event.getIdempotencyKey(), e);
        }
    }
}
