package com.paymentengine.websocket;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;

/** Reads what has already happened to a payment from the ledger. */
@Repository
@RequiredArgsConstructor
public class PaymentHistory {

    private final JdbcClient jdbcClient;

    public List<PaymentUpdate> of(String paymentId) {
        return jdbcClient.sql("""
                        SELECT event_id, payment_id, event_type, amount, currency, reference_id,
                               event_timestamp AS timestamp
                        FROM payment_ledger WHERE payment_id = :paymentId
                        ORDER BY event_timestamp, id
                        """)
                .param("paymentId", paymentId)
                .query(PaymentUpdate.class)
                .list();
    }
}
