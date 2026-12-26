package com.paymentengine.api;

import com.paymentengine.config.ApiKeyFilter;
import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import com.paymentengine.producer.PaymentPublishException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = PaymentController.class,
        properties = "payment-engine.api-keys.test=" + PaymentControllerTest.API_KEY)
@EnableConfigurationProperties(PaymentEngineProperties.class)
class PaymentControllerTest {

    static final String API_KEY = "test-key-0123456789-0123456789-0123";
    private static final String PAYMENT = """
            {"userId": "usr_1", "amount": 1500.50, "currency": "INR", "gateway": "razorpay"}""";

    @Autowired
    private MockMvc mvc;

    @MockBean
    private PaymentEventProducer producer;

    @Test
    void createPaymentPublishesInitiatedEvent() throws Exception {
        send("/api/payments", PAYMENT)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.paymentId", startsWith("pay_")))
                .andExpect(jsonPath("$.eventType").value("PAYMENT_INITIATED"));

        PaymentEvent event = publishedEvent();
        assertThat(event.getEventType()).isEqualTo(PaymentEventType.PAYMENT_INITIATED);
        assertThat(event.getAmount()).isEqualByComparingTo("1500.50");
    }

    @Test
    void refundUsesPaymentIdAndReferenceId() throws Exception {
        send("/api/payments/pay_abc-123/events", event("PAYMENT_REFUNDED", "\"rfnd_1\""))
                .andExpect(status().isAccepted());

        assertThat(publishedEvent().getIdempotencyKey()).isEqualTo("pay_abc-123_PAYMENT_REFUNDED_rfnd_1");
    }

    @Test
    void invalidPaymentListsEveryBadField() throws Exception {
        send("/api/payments", """
                {"userId": "", "amount": -5, "currency": "rupees"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.userId").exists())
                .andExpect(jsonPath("$.errors.amount").exists())
                .andExpect(jsonPath("$.errors.currency").exists())
                .andExpect(jsonPath("$.errors.gateway").exists());

        verifyNoInteractions(producer);
    }

    @Test
    void invalidEventsAreRejected() throws Exception {
        send("/api/payments/pay_1/events", event("PAYMENT_REFUNDED", "null"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.referenceId[0]").value("is required for refunds and disputes"));
        send("/api/payments/pay_1/events", event("PAYMENT_INITIATED", "null"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.eventType").exists());
        send("/api/payments/pay_1/events", event("NOT_A_TYPE", "null")).andExpect(status().isBadRequest());

        verifyNoInteractions(producer);
    }

    @Test
    void rejectsRequestsWithoutAValidKey() throws Exception {
        mvc.perform(post("/api/payments").contentType(MediaType.APPLICATION_JSON).content(PAYMENT))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.detail").exists());
        mvc.perform(post("/api/payments/pay_1/events").header(ApiKeyFilter.HEADER, "wrong")
                        .contentType(MediaType.APPLICATION_JSON).content(event("PAYMENT_SUCCESS", "null")))
                .andExpect(status().isUnauthorized());

        verifyNoInteractions(producer);
    }

    @Test
    void returns503WhenKafkaDoesNotConfirm() throws Exception {
        doThrow(new PaymentPublishException("down", null)).when(producer).publish(any());

        send("/api/payments", PAYMENT).andExpect(status().isServiceUnavailable());
    }

    private ResultActions send(String path, String body) throws Exception {
        return mvc.perform(post(path).header(ApiKeyFilter.HEADER, API_KEY)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    private PaymentEvent publishedEvent() {
        ArgumentCaptor<PaymentEvent> captor = ArgumentCaptor.forClass(PaymentEvent.class);
        verify(producer).publish(captor.capture());
        return captor.getValue();
    }

    private static String event(String type, String referenceId) {
        return """
                {"eventType": "%s", "referenceId": %s, "userId": "usr_1",
                 "amount": 500, "currency": "INR", "gateway": "razorpay"}""".formatted(type, referenceId);
    }
}
