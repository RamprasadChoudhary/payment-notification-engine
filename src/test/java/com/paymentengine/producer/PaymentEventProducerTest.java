package com.paymentengine.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "spring.autoconfigure.exclude="
        + "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
        + "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration")
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class PaymentEventProducerTest {

    private static final String TOPIC = "payment.events";

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    void publishesJsonKeyedByPaymentId() throws Exception {
        PaymentEvent event = PaymentEvent.of("pay_1", "usr_1", new BigDecimal("1500.50"), "INR",
                PaymentEventType.PAYMENT_SUCCESS, "razorpay", "txn_1", null, Map.of("orderId", "ord_1"));

        producer.publish(event);

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps("producer-test", "false", broker),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(TOPIC));
            ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, TOPIC);
            JsonNode json = new ObjectMapper().readTree(record.value());

            assertThat(record.key()).isEqualTo("pay_1");
            assertThat(json.get("amount").decimalValue()).isEqualByComparingTo("1500.50");
            assertThat(json.get("eventType").asText()).isEqualTo("PAYMENT_SUCCESS");
            assertThat(json.get("idempotencyKey").asText()).isEqualTo("pay_1_PAYMENT_SUCCESS");
            assertThat(Instant.parse(json.get("timestamp").asText())).isEqualTo(event.getTimestamp());
            assertThat(json.at("/metadata/orderId").asText()).isEqualTo("ord_1");
            assertThat(consumer.partitionsFor(TOPIC)).hasSize(12);
        }
    }
}
