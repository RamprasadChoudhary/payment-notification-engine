package com.paymentengine.ledger;

import com.paymentengine.EmbeddedPostgresConfig;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

/** Runs the real path: producer, Kafka, consumer, PostgreSQL. */
@SpringBootTest(properties = "payment-engine.retry.initial-interval-ms=100")
@Import(EmbeddedPostgresConfig.class)
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class LedgerConsumerTest {

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @SpyBean
    private LedgerRepository repository;

    @Test
    void recordsEventWithMetadataAsJson() {
        PaymentEvent event = event("pay_record", PaymentEventType.PAYMENT_REFUNDED, "rfnd_1");
        producer.publish(event);
        awaitTypes("pay_record", "PAYMENT_REFUNDED");

        Map<String, Object> row = jdbcClient.sql("""
                SELECT event_id, amount, reference_id, metadata ->> 'orderId' AS order_id
                FROM payment_ledger WHERE payment_id = 'pay_record'""").query().singleRow();
        assertThat(row.get("event_id")).isEqualTo(event.getEventId());
        assertThat((BigDecimal) row.get("amount")).isEqualByComparingTo("1500.50");
        assertThat(row.get("reference_id")).isEqualTo("rfnd_1");
        assertThat(row.get("order_id")).isEqualTo("ord_1");
    }

    @Test
    void findsWhatAPaymentWasCreatedWith() {
        producer.publish(event("pay_find", PaymentEventType.PAYMENT_INITIATED, null));
        producer.publish(event("pay_find", PaymentEventType.PAYMENT_SUCCESS, null));
        awaitTypes("pay_find", "PAYMENT_INITIATED", "PAYMENT_SUCCESS");

        InitiatedPayment payment = repository.findInitiated("pay_find").orElseThrow();
        assertThat(payment.userId()).isEqualTo("usr_1");
        assertThat(payment.amount()).isEqualByComparingTo("1500.50");
        assertThat(payment.currency()).isEqualTo("INR");
        assertThat(repository.findInitiated("pay_missing")).isEmpty();
    }

    @Test
    void skipsDuplicates() {
        PaymentEvent success = event("pay_dup", PaymentEventType.PAYMENT_SUCCESS, null);
        producer.publish(success);
        producer.publish(success);
        producer.publish(event("pay_dup", PaymentEventType.PAYMENT_SUCCESS, null));
        // Same partition, so once this row exists the duplicates before it were processed.
        producer.publish(event("pay_dup", PaymentEventType.PAYMENT_REFUNDED, "rfnd_1"));

        awaitTypes("pay_dup", "PAYMENT_SUCCESS", "PAYMENT_REFUNDED");
    }

    @Test
    void recordsASecondPaymentForARefundOnlyOnce() {
        PaymentEvent second = success("pay_twice", "txn_2");
        producer.publish(success("pay_twice", "txn_1"));
        producer.publish(success("pay_twice", "txn_1"));
        producer.publish(success("pay_twice", null));
        producer.publish(second);
        producer.publish(second);
        // Same partition, so once this row exists the events before it were processed.
        producer.publish(event("pay_twice", PaymentEventType.PAYMENT_REFUNDED, "rfnd_1"));
        awaitTypes("pay_twice", "PAYMENT_SUCCESS", "PAYMENT_REFUNDED");

        Map<String, Object> row = jdbcClient.sql("SELECT * FROM duplicate_payment WHERE payment_id = 'pay_twice'")
                .query().singleRow();
        assertThat(row).containsEntry("gateway_txn_id", "txn_2").containsEntry("first_gateway_txn_id", "txn_1")
                .containsEntry("user_id", "usr_1").containsEntry("currency", "INR");
        assertThat((BigDecimal) row.get("amount")).isEqualByComparingTo("1500.50");
    }

    @Test
    void unprocessableMessagesDoNotBlockThePartition() throws Exception {
        var factory = new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker), new StringSerializer(), new StringSerializer());
        try {
            KafkaTemplate<String, String> raw = new KafkaTemplate<>(factory);
            raw.send("payment.events", "pay_poison", "not json").get();
            raw.send("payment.events", "pay_poison", "{}").get();
        } finally {
            factory.destroy();
        }
        producer.publish(event("pay_poison", PaymentEventType.PAYMENT_SUCCESS, null));

        awaitTypes("pay_poison", "PAYMENT_SUCCESS");
    }

    @Test
    void retriesWhenTheDatabaseFailsBriefly() {
        var down = new TransientDataAccessResourceException("database down");
        doThrow(down, down).doCallRealMethod().when(repository).append(any());

        producer.publish(event("pay_retry", PaymentEventType.PAYMENT_SUCCESS, null));

        awaitTypes("pay_retry", "PAYMENT_SUCCESS");
    }

    private void awaitTypes(String paymentId, String... types) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            List<String> recorded = jdbcClient
                    .sql("SELECT event_type FROM payment_ledger WHERE payment_id = ? ORDER BY id")
                    .param(paymentId).query(String.class).list();
            assertThat(recorded).containsExactly(types);
        });
    }

    private static PaymentEvent success(String paymentId, String gatewayTxnId) {
        return PaymentEvent.of(paymentId, "usr_1", new BigDecimal("1500.50"), "INR",
                PaymentEventType.PAYMENT_SUCCESS, "razorpay", gatewayTxnId, null, null);
    }

    private static PaymentEvent event(String paymentId, PaymentEventType type, String referenceId) {
        return PaymentEvent.of(paymentId, "usr_1", new BigDecimal("1500.50"), "INR",
                type, "razorpay", "txn_1", referenceId, Map.of("orderId", "ord_1"));
    }
}
