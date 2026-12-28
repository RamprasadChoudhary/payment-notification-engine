package com.paymentengine.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * A dead letter that could not be repaired automatically and needs a person to look at it.
 * Kept in PostgreSQL because Kafka deletes old messages.
 */
@Entity
@Table(
    name = "unresolved_failure",
    // One row per failed message and consumer group, even if the dead letter is delivered twice.
    uniqueConstraints = @UniqueConstraint(
        name = "uk_unresolved_failure_source",
        columnNames = {"source_topic", "source_partition", "source_offset", "failed_consumer_group"})
)
@Data
@NoArgsConstructor
public class UnresolvedFailure {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "source_topic", nullable = false)
    private String sourceTopic;

    @Column(name = "source_partition", nullable = false)
    private int sourcePartition;

    @Column(name = "source_offset", nullable = false)
    private long sourceOffset;

    @Column(name = "failed_consumer_group", nullable = false)
    private String failedConsumerGroup;

    @Column(name = "error_code", nullable = false)
    private String errorCode;

    /**
     * The whole DlqEnvelope as JSON. Text rather than jsonb, because jsonb rejects
     * some characters that an unreadable message may contain.
     */
    @Column(name = "envelope", nullable = false, columnDefinition = "text")
    private String envelope;

    @Column(name = "recorded_at", nullable = false)
    private Instant recordedAt;

    /** When a person was told about it by email. Null means not yet. */
    @Column(name = "alerted_at")
    private Instant alertedAt;
}
