package com.paymentengine.notification;

import com.paymentengine.model.PaymentEvent;

import java.math.BigDecimal;

/** What the user is told. SMS uses only the body, so it has to make sense without the subject. */
public record NotificationMessage(String subject, String body) {

    static NotificationMessage forEvent(PaymentEvent event) {
        String amount = event.getCurrency() + " " + format(event.getAmount());
        String payment = "Payment ID: " + event.getPaymentId();
        return switch (event.getEventType()) {
            case PAYMENT_SUCCESS -> new NotificationMessage("Payment successful",
                    "Your payment of " + amount + " was successful. " + payment);
            case PAYMENT_FAILED -> new NotificationMessage("Payment failed",
                    "Your payment of " + amount + " failed. " + payment);
            case PAYMENT_REFUNDED -> new NotificationMessage("Refund issued",
                    "A refund of " + amount + " was issued. " + payment
                            + ", refund ID: " + event.getReferenceId());
            case PAYMENT_DISPUTED -> new NotificationMessage("Payment disputed",
                    "A dispute of " + amount + " was opened. " + payment
                            + ", dispute ID: " + event.getReferenceId());
            case PAYMENT_INITIATED, PAYMENT_PROCESSING ->
                    throw new IllegalArgumentException(event.getEventType() + " is not sent to users");
        };
    }

    /** At least two decimals, and never fewer than the amount really has. */
    private static String format(BigDecimal amount) {
        return amount.setScale(Math.max(2, amount.stripTrailingZeros().scale())).toPlainString();
    }
}
