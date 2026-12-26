package com.paymentengine.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

/**
 * PaymentLedger is the JPA entity that maps to the payment_ledger table in PostgreSQL.
 *
 * Every PaymentEvent consumed by ledger-cg produces exactly one row here.
 * This table is APPEND-ONLY — rows are never updated or deleted.
 * It is the source of truth for all payment state transitions.
 *
 * Why append-only?
 *   - Makes auditing trivial: replay all rows for a paymentId to reconstruct full history.
 *   - No UPDATE locks — high write throughput, no deadlocks.
 *   - Immutable audit trail for compliance (RBI regulations require payment audit logs).
 */
@Entity
@Table(
    name = "payment_ledger",
    indexes = {
        // Fast lookup for: "give me all events for payment pay_abc123"
        @Index(name = "idx_payment_id", columnList = "payment_id"),

        // Fast lookup for: "give me all payments for user usr_xyz"
        @Index(name = "idx_user_id", columnList = "user_id"),

        // Unique constraint: prevents ledger-cg from inserting the same event twice.
        // ON CONFLICT (idempotency_key) DO NOTHING is enforced at DB level.
        @Index(name = "idx_idempotency_key", columnList = "idempotency_key", unique = true),

        // Fast lookup for date-range queries in reconciliation
        @Index(name = "idx_event_timestamp", columnList = "event_timestamp")
    }
)
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentLedger {

    /**
     * Auto-generated surrogate key.
     * Using IDENTITY strategy — Postgres SERIAL / BIGSERIAL column.
     * This is just the database row ID. Use paymentId for business logic.
     */
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * The Kafka event's eventId. Stored for tracing:
     * "give me the Kafka message that created this row."
     */
    @Column(name = "event_id", nullable = false, unique = true)
    private String eventId;

    /**
     * Groups all ledger rows belonging to the same payment.
     * Query: SELECT * FROM payment_ledger WHERE payment_id = 'pay_abc123'
     * gives the full state machine history in timestamp order.
     */
    @Column(name = "payment_id", nullable = false)
    private String paymentId;

    @Column(name = "user_id", nullable = false)
    private String userId;

    /**
     * DECIMAL(19,4): 19 total digits, 4 after decimal point.
     * Handles amounts up to 999,999,999,999,999.9999 — more than enough.
     * Maps to BigDecimal in Java — no floating point errors.
     */
    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(name = "currency", nullable = false, length = 3)
    private String currency;

    /**
     * Stored as a VARCHAR in the DB.
     * @Enumerated(EnumType.STRING) means Postgres stores "PAYMENT_SUCCESS"
     * not "4" (the enum ordinal). Ordinal storage breaks if you ever
     * reorder the enum — always use STRING.
     */
    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false)
    private PaymentEventType eventType;

    @Column(name = "gateway", nullable = false)
    private String gateway;

    @Column(name = "gateway_txn_id")
    private String gatewayTxnId;

    /** Refund or dispute ID. Null for all other event types. */
    @Column(name = "reference_id")
    private String referenceId;

    /**
     * Unique key = paymentId + "_" + eventType, plus "_" + referenceId for refunds and disputes.
     * The UNIQUE index above means if ledger-cg processes the same
     * Kafka event twice (at-least-once delivery), the second INSERT
     * hits a unique constraint and is silently ignored via:
     *   INSERT ... ON CONFLICT (idempotency_key) DO NOTHING
     * This is the DB-level idempotency guard for ledger writes.
     */
    @Column(name = "idempotency_key", nullable = false, unique = true)
    private String idempotencyKey;

    /**
     * JSON blob for flexible extra data: orderId, retryCount, userAgent, etc.
     * @JdbcTypeCode(SqlTypes.JSON) tells Hibernate to serialise the map
     * to JSON and store it in Postgres's native jsonb type.
     */
    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "metadata", columnDefinition = "jsonb")
    private Map<String, Object> metadata;

    /** When the original payment event happened. Copied from PaymentEvent. */
    @Column(name = "event_timestamp", nullable = false)
    private Instant eventTimestamp;

    /** When ledger-cg wrote this row. Differs from eventTimestamp by processing lag. */
    @Column(name = "persisted_at", nullable = false)
    private Instant persistedAt;

    // ── Factory method ──────────────────────────────────────────────────────

    public static PaymentLedger fromEvent(PaymentEvent event) {
        return PaymentLedger.builder()
                .eventId(event.getEventId())
                .paymentId(event.getPaymentId())
                .userId(event.getUserId())
                .amount(event.getAmount())
                .currency(event.getCurrency())
                .eventType(event.getEventType())
                .gateway(event.getGateway())
                .gatewayTxnId(event.getGatewayTxnId())
                .referenceId(event.getReferenceId())
                .idempotencyKey(event.getIdempotencyKey())
                .metadata(event.getMetadata())
                .eventTimestamp(event.getTimestamp())
                .persistedAt(Instant.now())
                .build();
    }
}