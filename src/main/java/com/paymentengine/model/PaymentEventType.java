package com.paymentengine.model;

/**
 * All possible states a payment can transition through.
 *
 * State machine:
 *
 *   INITIATED ──▶ PROCESSING ──┬──▶ SUCCESS ──┬──▶ REFUNDED
 *                              │              └──▶ DISPUTED
 *                              └──▶ FAILED
 *
 * Rules:
 *  - Only one event per payment_id can have event_type = SUCCESS or FAILED.
 *  - REFUNDED and DISPUTED can only follow a SUCCESS, and may each happen more than once.
 *  - All events for one payment_id land on the same Kafka partition
 *    (because we use payment_id as the partition key), so ordering is guaranteed.
 */
public enum PaymentEventType {

    // Payment request received by Payment API. Assigned a payment_id.
    PAYMENT_INITIATED,

    // Handed off to payment gateway (Razorpay / PhonePe / Stripe).
    PAYMENT_PROCESSING,

    // Gateway confirmed debit from user's account. Terminal success state.
    PAYMENT_SUCCESS,

    // Gateway declined or network timeout after max retries. Terminal failure.
    PAYMENT_FAILED,

    // User or merchant raised a dispute after SUCCESS.
    PAYMENT_DISPUTED,

    // Merchant initiated refund after a SUCCESS.
    PAYMENT_REFUNDED;

    /**
     * Returns true for states that should trigger user notifications.
     * INITIATED and PROCESSING are internal states — users don't need an SMS for those.
     */
    public boolean isNotifiable() {
        return this == PAYMENT_SUCCESS
            || this == PAYMENT_FAILED
            || this == PAYMENT_REFUNDED
            || this == PAYMENT_DISPUTED;
    }

    /**
     * Returns true for states that can occur several times for one payment (e.g. partial refunds).
     * These events need a referenceId so each occurrence gets its own idempotency key.
     */
    public boolean isRepeatable() {
        return this == PAYMENT_REFUNDED
            || this == PAYMENT_DISPUTED;
    }

    /**
     * Returns true for states that represent a completed payment flow (no further transitions expected).
     */
    public boolean isTerminal() {
        return this == PAYMENT_SUCCESS
            || this == PAYMENT_FAILED;
    }
}