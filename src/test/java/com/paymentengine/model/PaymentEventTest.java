package com.paymentengine.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class PaymentEventTest {

    @Test
    void partialRefundsGetDifferentIdempotencyKeys() {
        assertThat(event(PaymentEventType.PAYMENT_REFUNDED, "rfnd_1").getIdempotencyKey())
                .isEqualTo("pay_1_PAYMENT_REFUNDED_rfnd_1");
        assertThat(event(PaymentEventType.PAYMENT_REFUNDED, "rfnd_2").getIdempotencyKey())
                .isEqualTo("pay_1_PAYMENT_REFUNDED_rfnd_2");
    }

    @Test
    void refundsAndDisputesRequireAReferenceId() {
        assertThatIllegalArgumentException().isThrownBy(() -> event(PaymentEventType.PAYMENT_REFUNDED, null));
        assertThatIllegalArgumentException().isThrownBy(() -> event(PaymentEventType.PAYMENT_DISPUTED, " "));
    }

    @Test
    void referenceIdCannotBypassDeduplicationOfOneTimeEvents() {
        PaymentEvent event = event(PaymentEventType.PAYMENT_SUCCESS, "anything");

        assertThat(event.getIdempotencyKey()).isEqualTo("pay_1_PAYMENT_SUCCESS");
        assertThat(event.getReferenceId()).isNull();
    }

    private static PaymentEvent event(PaymentEventType type, String referenceId) {
        return PaymentEvent.of("pay_1", "usr_1", new BigDecimal("10.00"), "INR",
                type, "razorpay", null, referenceId, null);
    }
}
