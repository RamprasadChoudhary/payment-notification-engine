package com.paymentengine.ledger;

import com.paymentengine.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * ledger-cg: writes every payment event to the ledger.
 *
 * The Kafka offset is committed only after this method returns, so a crash causes a
 * redelivery rather than a lost row. The ledger's unique key then skips the duplicate.
 */
@Component
@RequiredArgsConstructor
public class LedgerConsumer {

    public static final String GROUP_ID = "ledger-cg";

    private final LedgerWriter writer;

    @KafkaListener(groupId = GROUP_ID, topics = "${payment-engine.topics.payment-events}")
    void onPaymentEvent(PaymentEvent event) {
        writer.write(event);
    }
}
