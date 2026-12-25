package com.paymentengine.api;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;

import java.time.Instant;

public record PaymentEventResponse(String paymentId, String eventId, PaymentEventType eventType, Instant timestamp) {

    static PaymentEventResponse from(PaymentEvent event) {
        return new PaymentEventResponse(
                event.getPaymentId(), event.getEventId(), event.getEventType(), event.getTimestamp());
    }
}
