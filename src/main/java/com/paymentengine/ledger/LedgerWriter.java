package com.paymentengine.ledger;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.model.PaymentLedger;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Writes an event to the ledger, for ledger-cg and for replays by reconciliation-cg.
 *
 * An event that is already in the ledger is normally a harmless repeat. The exception is a success
 * with another gateway transaction: then the customer has paid twice. That is checked here and not
 * when the webhook arrives, because only the ledger's unique key reliably shows which came first.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LedgerWriter {

    private final LedgerRepository repository;

    /** Safe to call again for the same event. */
    public void write(PaymentEvent event) {
        PaymentLedger row = PaymentLedger.fromEvent(event);
        if (repository.append(row)) {
            log.info("Recorded {} for {}", event.getEventType(), event.getPaymentId());
        } else if (event.getEventType() == PaymentEventType.PAYMENT_SUCCESS && event.getGatewayTxnId() != null
                && repository.appendDuplicatePayment(row)) {
            log.error("Needs a refund: {} was paid again with {} transaction {}",
                    event.getPaymentId(), event.getGateway(), event.getGatewayTxnId());
        } else {
            log.info("Skipped duplicate {}", event.getIdempotencyKey());
        }
    }
}
