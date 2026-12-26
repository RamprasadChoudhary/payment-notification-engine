package com.paymentengine.ledger;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.model.PaymentLedger;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;

/**
 * Appends rows to payment_ledger. Uses SQL rather than JPA save() because JPA has no
 * ON CONFLICT DO NOTHING, which skips duplicates without raising an error.
 */
@Repository
@RequiredArgsConstructor
public class LedgerRepository {

    private static final String INSERT = """
            INSERT INTO payment_ledger (
                event_id, payment_id, user_id, amount, currency, event_type, gateway, gateway_txn_id,
                reference_id, idempotency_key, metadata, event_timestamp, persisted_at)
            VALUES (
                :eventId, :paymentId, :userId, :amount, :currency, :eventType, :gateway, :gatewayTxnId,
                :referenceId, :idempotencyKey, CAST(:metadata AS jsonb), :eventTimestamp, :persistedAt)
            ON CONFLICT (idempotency_key) DO NOTHING
            """;

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper;

    /** @return true if the row was added, false if its idempotency key is already in the ledger */
    public boolean append(PaymentLedger row) {
        return jdbcClient.sql(INSERT)
                .param("eventId", row.getEventId())
                .param("paymentId", row.getPaymentId())
                .param("userId", row.getUserId())
                .param("amount", row.getAmount())
                .param("currency", row.getCurrency())
                // Missing required values stay null so the NOT NULL constraints reject the row.
                .param("eventType", row.getEventType() == null ? null : row.getEventType().name())
                .param("gateway", row.getGateway())
                .param("gatewayTxnId", row.getGatewayTxnId())
                .param("referenceId", row.getReferenceId())
                .param("idempotencyKey", row.getIdempotencyKey())
                .param("metadata", toJson(row.getMetadata()))
                .param("eventTimestamp", toUtc(row.getEventTimestamp()))
                .param("persistedAt", toUtc(row.getPersistedAt()))
                .update() == 1;
    }

    /** Empty if the payment does not exist or ledger-cg has not written it yet. */
    public Optional<InitiatedPayment> findInitiated(String paymentId) {
        return jdbcClient.sql("""
                        SELECT user_id, amount, currency FROM payment_ledger
                        WHERE payment_id = :paymentId AND event_type = 'PAYMENT_INITIATED'
                        """)
                .param("paymentId", paymentId)
                .query(InitiatedPayment.class)
                .optional();
    }

    private String toJson(Map<String, Object> metadata) {
        if (metadata == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(metadata);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Metadata cannot be written as JSON", e);
        }
    }

    private static OffsetDateTime toUtc(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }
}
