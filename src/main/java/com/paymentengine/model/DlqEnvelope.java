package com.paymentengine.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DlqEnvelope wraps a failed PaymentEvent with error context before
 * publishing to payment.dlq.
 *
 * Why wrap instead of forwarding the raw event?
 *   The raw event alone tells you WHAT failed, not WHY or WHEN or HOW MANY TIMES.
 *   reconciliation-cg needs all of that to decide: retry, alert, or escalate.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DlqEnvelope {

    /**
     * The original event that could not be processed.
     * Full object preserved — so it can be replayed to payment.events
     * once the root cause is fixed, without losing any data.
     */
    private PaymentEvent originalEvent;

    /**
     * Which consumer group gave up on this event.
     * e.g. "notification-cg", "ledger-cg"
     *
     * Critical for triage — a SendGrid failure in notification-cg
     * needs a different fix than a Postgres timeout in ledger-cg.
     */
    private String failedConsumerGroup;

    /**
     * The exception message from the last failed attempt.
     * e.g. "Connection refused: redis/127.0.0.1:6379"
     */
    private String errorMessage;

    /**
     * Short machine-readable error category.
     * Lets reconciliation-cg route alerts to the right team.
     * e.g. "DOWNSTREAM_TIMEOUT", "DB_CONSTRAINT_VIOLATION", "DESERIALIZATION_ERROR"
     */
    private String errorCode;

    /** Total number of attempts made before giving up. Always = MAX_RETRIES (3). */
    private int retryCount;

    /** When the very first attempt failed. Useful for SLA tracking. */
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant firstFailureAt;

    /** When the last retry failed. firstFailureAt to lastFailureAt = total retry window. */
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant lastFailureAt;

    // ── Factory method ──────────────────────────────────────────────────────

    public static DlqEnvelope of(PaymentEvent originalEvent,
                                 String failedConsumerGroup,
                                 Exception lastException,
                                 int retryCount,
                                 Instant firstFailureAt) {
        return DlqEnvelope.builder()
                .originalEvent(originalEvent)
                .failedConsumerGroup(failedConsumerGroup)
                .errorMessage(lastException.getMessage())
                .errorCode(lastException.getClass().getSimpleName())
                .retryCount(retryCount)
                .firstFailureAt(firstFailureAt)
                .lastFailureAt(Instant.now())
                .build();
    }
}