package com.paymentengine.producer;

/** Kafka did not confirm that it stored the event. */
public class PaymentPublishException extends RuntimeException {

    public PaymentPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
