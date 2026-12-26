package com.paymentengine.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * PaymentEvent is the single message type that flows through payment.events topic.
 *
 * Producer creates it → Kafka serialises to JSON → All consumers deserialise it.
 *
 * Why @Data + @Builder (Lombok)?
 *   - @Data generates: getters, setters, equals(), hashCode(), toString()
 *   - @Builder lets us write: PaymentEvent.builder().paymentId("x").build()
 *     instead of a 10-argument constructor call.
 *   - @NoArgsConstructor + @AllArgsConstructor are required by Jackson's
 *     JSON deserialiser — it needs a no-arg constructor to instantiate the object.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {

    /**
     * Unique ID for THIS specific event.
     * One payment produces multiple events (INITIATED, PROCESSING, SUCCESS).
     * Each has its own eventId but the same paymentId.
     *
     * We use UUID v4. Production systems often use UUID v7 (time-sortable)
     * for better database index performance.
     */
    private String eventId;

    /**
     * The payment this event belongs to.
     * PARTITION KEY — all events for the same payment land on the same
     * Kafka partition, guaranteeing ordering of state transitions.
     */
    private String paymentId;

    /** Who made the payment. Used by notification-cg to address emails/SMS. */
    private String userId;

    /**
     * Amount. BigDecimal, not double.
     * Never use double/float for money — floating point precision errors
     * can cause 1500.00 to be stored as 1499.9999999998. BigDecimal is exact.
     */
    private BigDecimal amount;

    /** ISO 4217 currency code. e.g. "INR", "USD". */
    private String currency;

    /** The state transition this event represents. */
    private PaymentEventType eventType;

    /** Which payment gateway processed it. e.g. "razorpay", "phonepe". */
    private String gateway;

    /** The gateway's own transaction reference. Useful for reconciliation. */
    private String gatewayTxnId;

    /**
     * Identifies one refund or dispute, e.g. "rfnd_1". Required for those events
     * because a payment can have several; null for all other event types.
     */
    private String referenceId;

    /**
     * Idempotency key for consumer-side deduplication.
     *
     * Format: "{paymentId}_{eventType}", plus "_{referenceId}" for refunds and disputes.
     * Examples: "pay_abc123_PAYMENT_SUCCESS", "pay_abc123_PAYMENT_REFUNDED_rfnd_1"
     *
     * Before any consumer takes action, it checks Redis for this key.
     * If found, the message was already processed — skip it silently.
     * This makes re-delivery from at-least-once semantics completely safe.
     */
    private String idempotencyKey;

    /**
     * Schema version. Critical in production.
     * If you add a new field to PaymentEvent in v2, old consumers still
     * reading v1 messages must not crash. Version field lets consumers
     * handle schema evolution gracefully.
     */
    @Builder.Default
    private String schemaVersion = "1.0";

    /** When this event was created by the producer. Stored in UTC. */
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    /**
     * Flexible bag for extra context that doesn't warrant a top-level field.
     * Examples: orderId, retryCount, initiatedAt, userAgent.
     * Stored as JSON in the DB ledger's metadata column.
     */
    private Map<String, Object> metadata;

    // ── Factory method ──────────────────────────────────────────────────────
    //
    // Centralises the creation logic so every event is constructed consistently.
    // The producer calls this instead of building manually.

    public static PaymentEvent of(String paymentId,
                                  String userId,
                                  BigDecimal amount,
                                  String currency,
                                  PaymentEventType eventType,
                                  String gateway,
                                  String gatewayTxnId,
                                  String referenceId,
                                  Map<String, Object> metadata) {
        String idempotencyKey = paymentId + "_" + eventType.name();
        if (eventType.isRepeatable()) {
            if (referenceId == null || referenceId.isBlank()) {
                throw new IllegalArgumentException(eventType + " requires a referenceId");
            }
            idempotencyKey += "_" + referenceId;
        } else {
            referenceId = null;
        }

        return PaymentEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .paymentId(paymentId)
                .userId(userId)
                .amount(amount)
                .currency(currency)
                .eventType(eventType)
                .gateway(gateway)
                .gatewayTxnId(gatewayTxnId)
                .referenceId(referenceId)
                .idempotencyKey(idempotencyKey)
                .timestamp(Instant.now())
                .metadata(metadata)
                .build();
    }
}