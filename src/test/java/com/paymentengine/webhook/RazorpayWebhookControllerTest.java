package com.paymentengine.webhook;

import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.ledger.InitiatedPayment;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import com.paymentengine.producer.PaymentPublishException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** No API key is configured or sent here: the signature is what lets a webhook in. */
@WebMvcTest(controllers = RazorpayWebhookController.class, properties =
        "payment-engine.razorpay.webhook-secrets=" + RazorpayWebhookControllerTest.SECRET + ","
                + RazorpayWebhookControllerTest.OLD_SECRET)
@EnableConfigurationProperties(PaymentEngineProperties.class)
@Import({RazorpaySignature.class, RazorpayEventHandler.class})
class RazorpayWebhookControllerTest {

    static final String SECRET = "new-secret-0123456789-0123456789-0";
    static final String OLD_SECRET = "old-secret-0123456789-0123456789-0";
    private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.SECONDS);

    @Autowired
    private MockMvc mvc;

    @MockBean
    private LedgerRepository ledger;

    @MockBean
    private PaymentEventProducer producer;

    @BeforeEach
    void knownPayment() {
        when(ledger.findInitiated("pay_ours")).thenReturn(
                Optional.of(new InitiatedPayment("usr_1", new BigDecimal("1500.5000"), "INR")));
    }

    @ParameterizedTest
    @CsvSource({
            "payment.authorized, PAYMENT_PROCESSING",
            "payment.captured, PAYMENT_SUCCESS",
            "payment.failed, PAYMENT_FAILED"})
    void publishesPaymentEvents(String name, PaymentEventType type) throws Exception {
        send(body(name, 150050, "INR", "pay_ours", NOW)).andExpect(status().isOk());

        PaymentEvent event = published();
        assertThat(event.getEventType()).isEqualTo(type);
        assertThat(event.getPaymentId()).isEqualTo("pay_ours");
        assertThat(event.getUserId()).isEqualTo("usr_1");
        assertThat(event.getAmount()).isEqualByComparingTo("1500.50");
        assertThat(event.getGatewayTxnId()).isEqualTo("pay_Razorpay1");
        assertThat(event.getTimestamp()).isEqualTo(NOW);
        assertThat(event.getMetadata()).containsOnlyKeys("order_id", "method");
    }

    @ParameterizedTest
    @CsvSource({
            "refund.processed, pay_ours_PAYMENT_REFUNDED_rfnd_1, 500.00",
            "payment.dispute.created, pay_ours_PAYMENT_DISPUTED_disp_1, 1500.50"})
    void refundsAndDisputesUseTheirOwnIdAndAmount(String name, String key, String amount) throws Exception {
        send(body(name, 150050, "INR", "pay_ours", NOW)).andExpect(status().isOk());

        PaymentEvent event = published();
        assertThat(event.getIdempotencyKey()).isEqualTo(key);
        assertThat(event.getAmount()).isEqualByComparingTo(amount);
        assertThat(event.getGatewayTxnId()).isEqualTo("pay_Razorpay1");
    }

    @Test
    void understandsCurrenciesWithoutDecimals() throws Exception {
        when(ledger.findInitiated("pay_yen")).thenReturn(
                Optional.of(new InitiatedPayment("usr_1", new BigDecimal("295.0000"), "JPY")));

        send(body("payment.captured", 295, "JPY", "pay_yen", NOW)).andExpect(status().isOk());

        assertThat(published().getAmount()).isEqualByComparingTo("295");
    }

    @Test
    void rejectsMissingAndWrongSignatures() throws Exception {
        String body = body("payment.captured", 150050, "INR", "pay_ours", NOW);
        mvc.perform(post(RazorpayWebhookController.PATH).content(body)).andExpect(status().isUnauthorized());
        send(body, "").andExpect(status().isUnauthorized());
        send(body, sign(body, "another-secret-0123456789-01234567")).andExpect(status().isUnauthorized());
        send(body + " ", sign(body, SECRET)).andExpect(status().isUnauthorized());

        verifyNoInteractions(ledger, producer);
    }

    @Test
    void acceptsTheOldSecretWhileChangingIt() throws Exception {
        String body = body("payment.captured", 150050, "INR", "pay_ours", NOW);
        send(body, sign(body, OLD_SECRET)).andExpect(status().isOk());

        assertThat(published().getEventType()).isEqualTo(PaymentEventType.PAYMENT_SUCCESS);
    }

    @Test
    void doesNotTrustAnAmountThatDiffersFromTheLedger() throws Exception {
        send(body("payment.captured", 100, "INR", "pay_ours", NOW)).andExpect(status().isOk());
        send(body("payment.captured", 150050, "USD", "pay_ours", NOW)).andExpect(status().isOk());

        verifyNoInteractions(producer);
    }

    @Test
    void asksForARepeatOnlyWhileThePaymentMayStillAppear() throws Exception {
        when(ledger.findInitiated("pay_unknown")).thenReturn(Optional.empty());

        send(body("payment.captured", 100, "INR", "pay_unknown", NOW)).andExpect(status().isServiceUnavailable());
        send(body("payment.captured", 100, "INR", "pay_unknown", NOW.minus(Duration.ofHours(1))))
                .andExpect(status().isOk());

        verifyNoInteractions(producer);
    }

    @Test
    void acknowledgesEventsThatAreNotForThisApp() throws Exception {
        send(body("refund.created", 150050, "INR", "pay_ours", NOW)).andExpect(status().isOk());
        // Razorpay sends empty notes as a list.
        send(body("payment.captured", 150050, "INR", "pay_ours", NOW)
                .replace("{\"paymentId\": \"pay_ours\"}", "[]")).andExpect(status().isOk());

        verifyNoInteractions(ledger, producer);
    }

    @Test
    void asksForARepeatWhenKafkaDoesNotConfirm() throws Exception {
        doThrow(new PaymentPublishException("down", null)).when(producer).publish(any());

        send(body("payment.captured", 150050, "INR", "pay_ours", NOW)).andExpect(status().isServiceUnavailable());
    }

    @Test
    void rejectsHugeBodies() throws Exception {
        String body = "x".repeat(300 * 1024);
        send(body, sign(body, SECRET)).andExpect(status().isPayloadTooLarge());
    }

    private PaymentEvent published() {
        ArgumentCaptor<PaymentEvent> captor = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(producer).publish(captor.capture());
        return captor.getValue();
    }

    private ResultActions send(String body) throws Exception {
        return send(body, sign(body, SECRET));
    }

    private ResultActions send(String body, String signature) throws Exception {
        return mvc.perform(post(RazorpayWebhookController.PATH).contentType(MediaType.APPLICATION_JSON)
                .header("X-Razorpay-Signature", signature).content(body));
    }

    private static String sign(String body, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(), "HmacSHA256"));
        return HexFormat.of().formatHex(mac.doFinal(body.getBytes()));
    }

    /** Shaped like the samples in Razorpay's documentation. */
    private static String body(String event, long amount, String currency, String paymentId, Instant at) {
        return """
                {"entity": "event", "account_id": "acc_1", "event": "%s", "contains": ["payment"],
                 "payload": {
                  "payment": {"entity": {"id": "pay_Razorpay1", "entity": "payment", "amount": %d,
                    "currency": "%s", "order_id": "order_1", "method": "upi", "email": "a@example.com",
                    "contact": "+919876543210", "notes": {"paymentId": "%s"},
                    "error_code": null, "error_reason": ""}},
                  "refund": {"entity": {"id": "rfnd_1", "amount": 50000, "currency": "INR", "notes": []}},
                  "dispute": {"entity": {"id": "disp_1", "amount": 150050, "currency": "INR"}}},
                 "created_at": %d}""".formatted(event, amount, currency, paymentId, at.getEpochSecond());
    }
}
