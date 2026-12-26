package com.paymentengine.api;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.Map;

/** Body of POST /api/payments. Limits match the payment_ledger columns. */
public record CreatePaymentRequest(
        @NotBlank @Size(max = 100) String userId,
        @NotNull @Positive @Digits(integer = 15, fraction = 4) BigDecimal amount,
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be a 3-letter ISO code, e.g. INR") String currency,
        @NotBlank @Size(max = 100) String gateway,
        Map<String, Object> metadata) {
}
