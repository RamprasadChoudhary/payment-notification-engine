package com.paymentengine.dlq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;

@SpringBootTest(properties = "payment-engine.retry.initial-interval-ms=100")
@Import(EmbeddedPostgresConfig.class)
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class DeadLetterPublisherTest {

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @SpyBean
    private LedgerRepository repository;

    @SpyBean
    private DeadLetterPublisher deadLetters;

    @Test
    void movesEventAfterThreeAttemptsThenContinues() throws Exception {
        PaymentEvent failing = event("pay_fail", PaymentEventType.PAYMENT_PROCESSING);
        failLedgerWritesFor(failing);

        producer.publish(failing);
        producer.publish(event("pay_fail", PaymentEventType.PAYMENT_SUCCESS));

        JsonNode letter = awaitSingleDeadLetter("pay_fail");
        assertThat(letter.at("/originalEvent/eventId").asText()).isEqualTo(failing.getEventId());
        assertThat(letter.get("failedConsumerGroup").asText()).isEqualTo("ledger-cg");
        assertThat(letter.get("errorCode").asText()).isEqualTo("DB_ERROR");
        assertThat(letter.get("errorMessage").asText()).contains("database down");
        assertThat(letter.get("retryCount").asInt()).isEqualTo(3);
        assertThat(Instant.parse(letter.get("firstFailureAt").asText()))
                .isBefore(Instant.parse(letter.get("lastFailureAt").asText()));
        awaitLedgerRows("pay_fail", "PAYMENT_SUCCESS");
    }

    @Test
    void keepsTheTextOfUnreadableMessages() throws Exception {
        sendRaw("pay_unreadable", "not json");

        JsonNode letter = awaitSingleDeadLetter("pay_unreadable");
        assertThat(letter.get("rawMessage").asText()).isEqualTo("not json");
        assertThat(letter.get("originalEvent").isNull()).isTrue();
        assertThat(letter.get("sourceTopic").asText()).isEqualTo("payment.events");
        assertThat(letter.get("errorCode").asText()).isEqualTo("DESERIALIZATION_ERROR");
        assertThat(letter.get("retryCount").asInt()).isEqualTo(1);
    }

    @Test
    void doesNotRetryEventsMissingRequiredData() throws Exception {
        sendRaw("pay_incomplete", "{}");

        JsonNode letter = awaitSingleDeadLetter("pay_incomplete");
        assertThat(letter.get("errorCode").asText()).isEqualTo("DB_CONSTRAINT_VIOLATION");
        assertThat(letter.get("retryCount").asInt()).isEqualTo(1);
    }

    @Test
    void retriesTheEventWhenTheDeadLetterCannotBePublished() throws Exception {
        PaymentEvent failing = event("pay_dlq_down", PaymentEventType.PAYMENT_SUCCESS);
        failLedgerWritesFor(failing);
        doThrow(new KafkaException("dlq down")).doCallRealMethod().when(deadLetters).accept(any(), any(), any());

        producer.publish(failing);

        assertThat(awaitSingleDeadLetter("pay_dlq_down").get("retryCount").asInt()).isEqualTo(6);
    }

    private void failLedgerWritesFor(PaymentEvent event) {
        doThrow(new TransientDataAccessResourceException("database down")).when(repository)
                .append(argThat(row -> row != null && event.getEventId().equals(row.getEventId())));
    }

    private void sendRaw(String key, String value) throws Exception {
        var factory = new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer());
        try {
            new KafkaTemplate<>(factory).send("payment.events", key, value).get();
        } finally {
            factory.destroy();
        }
    }

    private JsonNode awaitSingleDeadLetter(String key) throws Exception {
        List<String> letters = new ArrayList<>();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps(UUID.randomUUID().toString(), "false", broker),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("payment.dlq"));
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    // Other consumer groups report unreadable messages too.
                    if (key.equals(record.key())
                            && record.value().contains("\"failedConsumerGroup\":\"ledger-cg\"")) {
                        letters.add(record.value());
                    }
                }
                return !letters.isEmpty();
            });
        }
        assertThat(letters).hasSize(1);
        return new ObjectMapper().readTree(letters.get(0));
    }

    private void awaitLedgerRows(String paymentId, String... types) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbcClient
                .sql("SELECT event_type FROM payment_ledger WHERE payment_id = ? ORDER BY id")
                .param(paymentId).query(String.class).list()).containsExactly(types));
    }

    private static PaymentEvent event(String paymentId, PaymentEventType type) {
        return PaymentEvent.of(paymentId, "usr_1", new BigDecimal("10.00"), "INR",
                type, "razorpay", null, null, null);
    }
}
