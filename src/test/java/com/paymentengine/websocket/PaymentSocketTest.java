package com.paymentengine.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.config.ApiKeyFilter;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.TestSocketUtils;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import redis.embedded.RedisServer;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/** Runs the real path: producer, Kafka, consumer, Redis, WebSocket client. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "payment-engine.api-keys.test=" + PaymentSocketTest.API_KEY)
@Import(EmbeddedPostgresConfig.class)
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class PaymentSocketTest {

    static final String API_KEY = "test-key-0123456789-0123456789-0123";
    private static final int REDIS_PORT = TestSocketUtils.findAvailableTcpPort();
    private static RedisServer redisServer;
    private static boolean consumerReady;

    @Autowired
    private PaymentEventProducer producer;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private StringRedisTemplate redis;

    @LocalServerPort
    private int port;

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.port", () -> REDIS_PORT);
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

    /** websocket-cg ignores events from before it joined, so wait until one gets through. */
    @BeforeEach
    void waitForConsumer() throws Exception {
        if (!consumerReady) {
            try (Client client = connect("pay_warmup")) {
                publishUntilReceived(client, "pay_warmup");
            }
            consumerReady = true;
        }
    }

    @Test
    void sendsHistoryThenLiveUpdatesInOrder() throws Exception {
        PaymentEvent initiated = event("pay_live", PaymentEventType.PAYMENT_INITIATED, null);
        producer.publish(initiated);
        awaitLedgerRows("pay_live", 1);

        try (Client client = connect("pay_live"); Client other = connect("pay_other")) {
            client.awaitTypes("PAYMENT_INITIATED");
            producer.publish(event("pay_live", PaymentEventType.PAYMENT_PROCESSING, null));
            producer.publish(event("pay_live", PaymentEventType.PAYMENT_SUCCESS, null));
            producer.publish(event("pay_live", PaymentEventType.PAYMENT_REFUNDED, "rfnd_1"));
            client.awaitTypes("PAYMENT_INITIATED", "PAYMENT_PROCESSING", "PAYMENT_SUCCESS", "PAYMENT_REFUNDED");

            // History and live updates must look the same to the client.
            JsonNode past = client.received.get(0);
            JsonNode live = client.received.get(3);
            assertThat(past.fieldNames()).toIterable().containsExactlyElementsOf(live::fieldNames)
                    .containsExactly("eventId", "paymentId", "eventType", "amount", "currency", "referenceId", "timestamp");
            assertThat(past.get("eventId").asText()).isEqualTo(initiated.getEventId());
            assertThat(past.get("amount").decimalValue()).isEqualByComparingTo("1500.50");
            assertThat(Instant.parse(past.get("timestamp").asText()))
                    .isCloseTo(initiated.getTimestamp(), within(1, ChronoUnit.MILLIS));
            assertThat(live.get("referenceId").asText()).isEqualTo("rfnd_1");
            assertThat(other.received).isEmpty();
        }
    }

    @Test
    void everyClientOfAPaymentIsUpdatedAndClosedOnesAreForgotten() throws Exception {
        try (Client first = connect("pay_shared"); Client second = connect("pay_shared")) {
            awaitSubscribers("pay_shared", 1);
            producer.publish(event("pay_shared", PaymentEventType.PAYMENT_PROCESSING, null));
            first.awaitTypes("PAYMENT_PROCESSING");
            second.awaitTypes("PAYMENT_PROCESSING");

            first.close();
            producer.publish(event("pay_shared", PaymentEventType.PAYMENT_SUCCESS, null));
            second.awaitTypes("PAYMENT_PROCESSING", "PAYMENT_SUCCESS");
        }
        awaitSubscribers("pay_shared", 0);
    }

    @Test
    void recoversFromARedisOutage() throws Exception {
        try (Client before = connect("pay_before")) {
            awaitSubscribers("pay_before", 1);
            redisServer.stop();
            try {
                try (Client during = connect("pay_during")) {
                    assertThat(during.closed.get(20, TimeUnit.SECONDS).getCode())
                            .isEqualTo(CloseStatus.SERVER_ERROR.getCode());
                }
                // Neither the ledger nor the partition waits for Redis.
                producer.publish(event("pay_during", PaymentEventType.PAYMENT_PROCESSING, null));
                awaitLedgerRows("pay_during", 1);
            } finally {
                redisServer = new RedisServer(REDIS_PORT);
                redisServer.start();
            }

            publishUntilReceived(before, "pay_before");
            try (Client after = connect("pay_during")) {
                after.awaitTypes("PAYMENT_PROCESSING");
                publishUntilReceived(after, "pay_during");
            }
        }
    }

    @Test
    void rejectsOtherWebsites() {
        WebSocketHttpHeaders headers = withKey();
        headers.setOrigin("https://evil.example");

        assertRejected(headers, "403");
    }

    @Test
    void rejectsClientsWithoutAnApiKey() {
        assertRejected(new WebSocketHttpHeaders(), "401");
    }

    private void assertRejected(WebSocketHttpHeaders headers, String status) {
        assertThatThrownBy(() -> new StandardWebSocketClient()
                .execute(new TextWebSocketHandler(), headers, uri("pay_1")).get(10, TimeUnit.SECONDS))
                .hasStackTraceContaining(status);
    }

    private static WebSocketHttpHeaders withKey() {
        var headers = new WebSocketHttpHeaders();
        headers.set(ApiKeyFilter.HEADER, API_KEY);
        return headers;
    }

    private void publishUntilReceived(Client client, String paymentId) {
        int before = client.received.size();
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500)).until(() -> {
            producer.publish(event(paymentId, PaymentEventType.PAYMENT_PROCESSING, null));
            return client.received.size() > before;
        });
    }

    private void awaitLedgerRows(String paymentId, int count) {
        await().atMost(Duration.ofSeconds(20)).until(() -> jdbcClient
                .sql("SELECT count(*) FROM payment_ledger WHERE payment_id = ?")
                .param(paymentId).query(Integer.class).single() == count);
    }

    /** All clients of one app instance share a single Redis subscription per payment. */
    private void awaitSubscribers(String paymentId, long count) {
        String script = "return redis.call('PUBSUB', 'NUMSUB', ARGV[1])[2]";
        await().atMost(Duration.ofSeconds(20)).until(() -> count == redis.execute(
                RedisScript.of(script, Long.class),
                List.of(), "payment-updates:" + paymentId));
    }

    private URI uri(String paymentId) {
        return URI.create("ws://localhost:" + port + "/ws/payments/" + paymentId);
    }

    private Client connect(String paymentId) throws Exception {
        Client client = new Client();
        client.session = new StandardWebSocketClient()
                .execute(client, withKey(), uri(paymentId)).get(10, TimeUnit.SECONDS);
        return client;
    }

    private static PaymentEvent event(String paymentId, PaymentEventType type, String referenceId) {
        return PaymentEvent.of(paymentId, "usr_1", new BigDecimal("1500.50"), "INR",
                type, "razorpay", null, referenceId, Map.of("orderId", "ord_1"));
    }

    private static class Client extends TextWebSocketHandler implements AutoCloseable {

        private final ObjectMapper objectMapper = new ObjectMapper();
        private final List<JsonNode> received = new CopyOnWriteArrayList<>();
        private final CompletableFuture<CloseStatus> closed = new CompletableFuture<>();
        private WebSocketSession session;

        @Override
        protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
            received.add(objectMapper.readTree(message.getPayload()));
        }

        @Override
        public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
            closed.complete(status);
        }

        private void awaitTypes(String... types) {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(received)
                    .extracting(update -> update.get("eventType").asText()).containsExactly(types));
        }

        @Override
        public void close() throws IOException {
            session.close();
        }
    }
}
