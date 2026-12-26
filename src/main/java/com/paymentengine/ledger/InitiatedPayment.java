package com.paymentengine.ledger;

import java.math.BigDecimal;

/** What was agreed when the payment was created. */
public record InitiatedPayment(String userId, BigDecimal amount, String currency) {
}
