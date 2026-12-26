package com.paymentengine.reconciliation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.model.DlqEnvelope;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

@Repository
@RequiredArgsConstructor
public class UnresolvedFailureRepository {

    private static final String INSERT = """
            INSERT INTO unresolved_failure (
                source_topic, source_partition, source_offset, failed_consumer_group,
                error_code, envelope, recorded_at)
            VALUES (:topic, :partition, :offset, :group, :errorCode, :envelope, :recordedAt)
            ON CONFLICT (source_topic, source_partition, source_offset, failed_consumer_group) DO NOTHING
            """;

    private final JdbcClient jdbcClient;
    private final ObjectMapper objectMapper;

    /** Does nothing if this failure is already recorded. */
    public void save(DlqEnvelope envelope) {
        jdbcClient.sql(INSERT)
                .param("topic", envelope.getSourceTopic())
                .param("partition", envelope.getSourcePartition())
                .param("offset", envelope.getSourceOffset())
                .param("group", envelope.getFailedConsumerGroup())
                .param("errorCode", envelope.getErrorCode())
                .param("envelope", toJson(envelope))
                .param("recordedAt", OffsetDateTime.now(ZoneOffset.UTC))
                .update();
    }

    private String toJson(DlqEnvelope envelope) {
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Dead letter cannot be written as JSON", e);
        }
    }
}
