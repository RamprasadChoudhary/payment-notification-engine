package com.paymentengine.reconciliation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.DlqEnvelope;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

@SpringBootTest(properties = "payment-engine.retry.initial-interval-ms=100")
@Import(EmbeddedPostgresConfig.class)
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class ReconciliationConsumerTest {

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private KafkaTemplate<String, DlqEnvelope> deadLetters;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @SpyBean
    private LedgerRepository ledger;

    @Test
    void replaysLedgerWritesOnceTheDatabaseIsBack() {
        var down = new TransientDataAccessResourceException("database down");
        // 3 attempts by ledger-cg, then 2 failed replays before the database recovers.
        doThrow(down, down, down, down, down).doCallRealMethod().when(ledger)
                .append(argThat(row -> row != null && "pay_replay".equals(row.getPaymentId())));

        producer.publish(PaymentEvent.of("pay_replay", "usr_1", new BigDecimal("10.00"), "INR",
                PaymentEventType.PAYMENT_SUCCESS, "razorpay", null, null, Map.of("orderId", "ord_1")));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbcClient
                .sql("SELECT metadata ->> 'orderId' FROM payment_ledger WHERE payment_id = 'pay_replay'")
                .query(String.class).list()).containsExactly("ord_1"));
        verify(ledger, atLeast(6)).append(argThat(row -> row != null && "pay_replay".equals(row.getPaymentId())));
        assertThat(unresolvedContaining("pay_replay")).isEmpty();
    }

    @Test
    void replaysNoticeASecondPayment() throws Exception {
        for (String txn : List.of("txn_1", "txn_2")) {
            DlqEnvelope failed = envelope(txn.hashCode(), "database down");
            failed.setOriginalEvent(PaymentEvent.of("pay_twice", "usr_1", new BigDecimal("10.00"), "INR",
                    PaymentEventType.PAYMENT_SUCCESS, "razorpay", txn, null, null));
            deadLetters.send("payment.dlq", "pay_twice", failed).get();
        }

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbcClient
                .sql("SELECT gateway_txn_id FROM duplicate_payment WHERE payment_id = 'pay_twice'")
                .query(String.class).list()).containsExactly("txn_2"));
    }

    @Test
    void recordsUnreadableMessagesAndSurvivesBadDeadLetters() throws Exception {
        // Same key, so the bad dead letters come first on the same partition.
        sendRaw("payment.dlq", "pay_bad", "not an envelope");
        sendRaw("payment.dlq", "pay_bad", "{}");
        sendRaw("payment.events", "pay_bad", "broken \u0000 message");

        awaitUnresolved("broken", "DESERIALIZATION_ERROR");
        String envelope = unresolvedContaining("broken").get(0).get("envelope").toString();
        assertThat(new ObjectMapper().readTree(envelope).get("rawMessage").asText())
                .isEqualTo("broken \u0000 message");
    }

    @Test
    void recordsRejectedReplaysOnlyOnce() throws Exception {
        DlqEnvelope rejected = envelope(1, "missing-amount");
        deadLetters.send("payment.dlq", "pay_rejected", rejected).get();
        deadLetters.send("payment.dlq", "pay_rejected", rejected).get();
        // Same partition, so once this is recorded both copies above were processed.
        deadLetters.send("payment.dlq", "pay_rejected", envelope(2, "marker")).get();

        awaitUnresolved("marker", "DB_ERROR");
        assertThat(unresolvedContaining("missing-amount")).hasSize(1);
    }

    private static DlqEnvelope envelope(long offset, String message) {
        return DlqEnvelope.builder()
                .originalEvent(PaymentEvent.builder().paymentId("pay_rejected").build())
                .sourceTopic("test.source").sourceOffset(offset)
                .failedConsumerGroup("ledger-cg").errorCode("DB_ERROR").errorMessage(message)
                .build();
    }

    private void awaitUnresolved(String text, String errorCode) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(unresolvedContaining(text))
                .singleElement().satisfies(row -> assertThat(row.get("error_code")).isEqualTo(errorCode)));
    }

    private List<Map<String, Object>> unresolvedContaining(String text) {
        // Other consumer groups report unreadable messages too.
        return jdbcClient.sql("""
                SELECT * FROM unresolved_failure
                WHERE position(? IN envelope) > 0 AND failed_consumer_group = 'ledger-cg'""")
                .param(text).query().listOfRows();
    }

    private void sendRaw(String topic, String key, String value) throws Exception {
        var factory = new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer());
        try {
            new KafkaTemplate<>(factory).send(topic, key, value).get();
        } finally {
            factory.destroy();
        }
    }
}
