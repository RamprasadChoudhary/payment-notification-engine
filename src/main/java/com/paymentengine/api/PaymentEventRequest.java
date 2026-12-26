package com.paymentengine.api;

import com.paymentengine.model.PaymentEventType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Body of POST /api/payments/{paymentId}/events. Limits match the payment_ledger columns.
 * For a refund or dispute, amount is the amount refunded or disputed.
 */
public record PaymentEventRequest(
        @NotNull PaymentEventType eventType,
        @NotBlank @Size(max = 100) String userId,
        @NotNull @Positive @Digits(integer = 15, fraction = 4) BigDecimal amount,
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be a 3-letter ISO code, e.g. INR") String currency,
        @NotBlank @Size(max = 100) String gateway,
        @Size(max = 100) String gatewayTxnId,
        @Size(max = 100) String referenceId,
        Map<String, Object> metadata) {

    @AssertTrue(message = "referenceId is required for refunds and disputes")
    boolean isReferenceIdPresentWhenNeeded() {
        return eventType == null || !eventType.isRepeatable() || (referenceId != null && !referenceId.isBlank());
    }

    @AssertTrue(message = "PAYMENT_INITIATED is only created by POST /api/payments")
    boolean isFollowUpEvent() {
        return eventType != PaymentEventType.PAYMENT_INITIATED;
    }
}
