package com.paymentengine.notification;

import com.icegreen.greenmail.junit5.GreenMailExtension;
import com.icegreen.greenmail.util.ServerSetupTest;
import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.model.UserContact;
import com.paymentengine.producer.PaymentEventProducer;
import jakarta.mail.internet.MimeMessage;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.TestSocketUtils;
import redis.embedded.RedisServer;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Runs the real path: producer, Kafka, consumer, PostgreSQL, Redis and an SMTP server. */
@SpringBootTest(properties = "payment-engine.retry.initial-interval-ms=100")
@Import(EmbeddedPostgresConfig.class)
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class NotificationConsumerTest {

    private static final int REDIS_PORT = TestSocketUtils.findAvailableTcpPort();
    private static RedisServer redisServer;

    @RegisterExtension
    static final GreenMailExtension SMTP =
            new GreenMailExtension(ServerSetupTest.SMTP.dynamicPort()).withPerMethodLifecycle(false);

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private UserContactRepository contacts;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private JdbcClient jdbcClient;

    @SpyBean
    private LoggingSmsSender sms;

    @SpyBean
    private SentNotifications sent;

    @DynamicPropertySource
    static void servers(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.port", () -> REDIS_PORT);
        registry.add("spring.mail.host", () -> "localhost");
        registry.add("spring.mail.port", () -> SMTP.getSmtp().getPort());
    }

    @BeforeAll
    static void startRedis() throws IOException {
        redisServer = new RedisServer(REDIS_PORT);
        redisServer.start();
    }

    @AfterAll
    static void stopRedis() throws IOException {
        redisServer.stop();
    }

    @Test
    void sendsEmailAndSms() throws Exception {
        contacts.save(new UserContact("usr_both", "both@example.com", "+910000000001"));

        producer.publish(event("usr_both", PaymentEventType.PAYMENT_SUCCESS));
        awaitSent("usr_both", PaymentEventType.PAYMENT_SUCCESS, "sms");

        MimeMessage mail = mailsTo("both@example.com").get(0);
        assertThat(mail.getSubject()).isEqualTo("Payment successful");
        assertThat(mail.getFrom()[0]).hasToString("payments@example.com");
        assertThat(mail.getContent().toString()).contains("INR 1500.50", "pay_usr_both");
        verify(sms).send(eq("+910000000001"), any());
        assertThat(redis.getExpire("notification-sent:email:pay_usr_both_PAYMENT_SUCCESS"))
                .isBetween(1L, Duration.ofDays(7).toSeconds());
    }

    @Test
    void skipsDuplicatesAndInternalStates() {
        contacts.save(new UserContact("usr_dup", "dup@example.com", null));

        producer.publish(event("usr_dup", PaymentEventType.PAYMENT_PROCESSING));
        producer.publish(event("usr_dup", PaymentEventType.PAYMENT_SUCCESS));
        producer.publish(event("usr_dup", PaymentEventType.PAYMENT_SUCCESS));
        // Same partition, so once this is sent the events before it were processed.
        producer.publish(event("usr_dup", PaymentEventType.PAYMENT_REFUNDED));
        awaitSent("usr_dup", PaymentEventType.PAYMENT_REFUNDED, "email");

        assertThat(mailsTo("dup@example.com")).extracting(MimeMessage::getSubject)
                .containsExactly("Payment successful", "Refund issued");
    }

    @Test
    void retriesOnlyTheChannelThatFailed() {
        contacts.save(new UserContact("usr_retry", "retry@example.com", "+910000000002"));
        doThrow(new IllegalStateException("provider down")).doCallRealMethod()
                .when(sms).send(eq("+910000000002"), any());

        producer.publish(event("usr_retry", PaymentEventType.PAYMENT_FAILED));
        awaitSent("usr_retry", PaymentEventType.PAYMENT_FAILED, "sms");

        verify(sms, times(2)).send(eq("+910000000002"), any());
        assertThat(mailsTo("retry@example.com")).hasSize(1);
    }

    @Test
    void recordsAFailureForAPersonAfterThreeAttempts() {
        contacts.save(new UserContact("usr_fail", "fail@example.com", "+910000000003"));
        doThrow(new IllegalStateException("provider down")).when(sms).send(eq("+910000000003"), any());

        producer.publish(event("usr_fail", PaymentEventType.PAYMENT_SUCCESS));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbcClient
                .sql("SELECT failed_consumer_group FROM unresolved_failure WHERE position('pay_usr_fail' IN envelope) > 0")
                .query(String.class).list()).containsExactly("notification-cg"));
        verify(sms, times(3)).send(eq("+910000000003"), any());
        assertThat(mailsTo("fail@example.com")).hasSize(1);
    }

    @Test
    void waitsForRedisInsteadOfRiskingARepeat() {
        contacts.save(new UserContact("usr_redis", "redis@example.com", null));
        String key = "pay_usr_redis_PAYMENT_SUCCESS";
        doThrow(new RedisConnectionFailureException("redis down")).doCallRealMethod()
                .when(sent).contains(key, "email");

        producer.publish(event("usr_redis", PaymentEventType.PAYMENT_SUCCESS));
        awaitSent("usr_redis", PaymentEventType.PAYMENT_SUCCESS, "email");

        verify(sent, times(2)).contains(key, "email");
        assertThat(mailsTo("redis@example.com")).hasSize(1);
    }

    @Test
    void usersWithoutContactDetailsDoNotBlockOthers() {
        contacts.save(new UserContact("usr_known", "known@example.com", null));

        // Same payment, so both events are on the same partition.
        producer.publish(event("pay_mixed", "usr_unknown", PaymentEventType.PAYMENT_SUCCESS));
        producer.publish(event("pay_mixed", "usr_known", PaymentEventType.PAYMENT_REFUNDED));
        await().atMost(Duration.ofSeconds(20)).until(() -> mailsTo("known@example.com").size() == 1);

        verify(sent, never()).contains(eq("pay_mixed_PAYMENT_SUCCESS"), any());
    }

    private void awaitSent(String userId, PaymentEventType type, String channel) {
        String key = "notification-sent:" + channel + ":" + event(userId, type).getIdempotencyKey();
        await().atMost(Duration.ofSeconds(20)).until(() -> redis.hasKey(key));
    }

    private static List<MimeMessage> mailsTo(String address) {
        return Stream.of(SMTP.getReceivedMessagesForDomain(address)).toList();
    }

    private static PaymentEvent event(String userId, PaymentEventType type) {
        return event("pay_" + userId, userId, type);
    }

    private static PaymentEvent event(String paymentId, String userId, PaymentEventType type) {
        return PaymentEvent.of(paymentId, userId, new BigDecimal("1500.50"), "INR",
                type, "razorpay", null, "ref_1", null);
    }
}
