package com.paymentengine.notification;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationMessageTest {

    @ParameterizedTest
    @CsvSource({"1500.5, 1500.50", "500, 500.00", "1E+3, 1000.00", "10.0000, 10.00", "0.1234, 0.1234"})
    void showsTheExactAmount(BigDecimal amount, String shown) {
        assertThat(message(PaymentEventType.PAYMENT_SUCCESS, amount).body())
                .isEqualTo("Your payment of INR " + shown + " was successful. Payment ID: pay_1");
    }

    @ParameterizedTest
    @EnumSource(PaymentEventType.class)
    void everyNotifiableTypeHasAMessage(PaymentEventType type) {
        if (type.isNotifiable()) {
            assertThat(message(type, BigDecimal.TEN).subject()).isNotBlank();
        }
    }

    @Test
    void refundsNameTheRefund() {
        assertThat(message(PaymentEventType.PAYMENT_REFUNDED, BigDecimal.TEN).body()).contains("ref_1");
    }

    private static NotificationMessage message(PaymentEventType type, BigDecimal amount) {
        return NotificationMessage.forEvent(
                PaymentEvent.of("pay_1", "usr_1", amount, "INR", type, "razorpay", null, "ref_1", null));
    }
}
