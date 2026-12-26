package com.paymentengine.ledger;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentLedger;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * ledger-cg: writes every payment event to the ledger.
 *
 * The Kafka offset is committed only after this method returns, so a crash causes a
 * redelivery rather than a lost row. The ledger's unique key then skips the duplicate.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LedgerConsumer {

    public static final String GROUP_ID = "ledger-cg";

    private final LedgerRepository repository;

    @KafkaListener(groupId = GROUP_ID, topics = "${payment-engine.topics.payment-events}")
    void onPaymentEvent(PaymentEvent event) {
        if (repository.append(PaymentLedger.fromEvent(event))) {
            log.info("Recorded {} for {}", event.getEventType(), event.getPaymentId());
        } else {
            log.info("Skipped duplicate {}", event.getIdempotencyKey());
        }
    }
}
