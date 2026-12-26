package com.paymentengine.websocket;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * What a client sees. Leaves out userId, gateway details and metadata, because any client with an
 * API key can follow any payment.
 */
public record PaymentUpdate(String eventId, String paymentId, PaymentEventType eventType, BigDecimal amount,
                            String currency, String referenceId, Instant timestamp) {

    static PaymentUpdate from(PaymentEvent event) {
        return new PaymentUpdate(event.getEventId(), event.getPaymentId(), event.getEventType(), event.getAmount(),
                event.getCurrency(), event.getReferenceId(), event.getTimestamp());
    }
}
