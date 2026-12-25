package com.paymentengine.api;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/** Returns 202 because Kafka has stored the event but consumers process it later. */
@RestController
@RequestMapping("/api/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentEventProducer producer;

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PaymentEventResponse createPayment(@Valid @RequestBody CreatePaymentRequest request) {
        return publish(PaymentEvent.of(
                "pay_" + UUID.randomUUID(),
                request.userId(),
                request.amount(),
                request.currency(),
                PaymentEventType.PAYMENT_INITIATED,
                request.gateway(),
                null,
                null,
                request.metadata()));
    }

    /**
     * Stands in for gateway callbacks until a real gateway is integrated.
     * It does not check that the payment exists or that the state change is allowed.
     */
    @PostMapping("/{paymentId:pay_[A-Za-z0-9-]{1,60}}/events")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PaymentEventResponse addEvent(@PathVariable String paymentId,
                                         @Valid @RequestBody PaymentEventRequest request) {
        return publish(PaymentEvent.of(
                paymentId,
                request.userId(),
                request.amount(),
                request.currency(),
                request.eventType(),
                request.gateway(),
                request.gatewayTxnId(),
                request.referenceId(),
                request.metadata()));
    }

    private PaymentEventResponse publish(PaymentEvent event) {
        producer.publish(event);
        return PaymentEventResponse.from(event);
    }
}
