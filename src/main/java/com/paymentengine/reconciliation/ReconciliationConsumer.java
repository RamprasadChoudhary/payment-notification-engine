package com.paymentengine.reconciliation;

import com.paymentengine.dlq.DeadLetterPublisher;
import com.paymentengine.ledger.LedgerConsumer;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.DlqEnvelope;
import com.paymentengine.model.PaymentLedger;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * reconciliation-cg: repairs what it can from payment.dlq and records the rest for a person.
 *
 * Ledger writes that failed because of the database are written to the ledger directly.
 * Republishing them to payment.events would make every other consumer group see them again.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReconciliationConsumer {

    private final LedgerRepository ledger;
    private final UnresolvedFailureRepository unresolvedFailures;

    @KafkaListener(
            groupId = "reconciliation-cg",
            topics = "${payment-engine.topics.payment-dlq}",
            containerFactory = "reconciliationContainerFactory",
            properties = "spring.json.value.default.type=com.paymentengine.model.DlqEnvelope")
    void onDeadLetter(DlqEnvelope envelope) {
        if (isFailedLedgerWrite(envelope) && replay(envelope)) {
            return;
        }
        unresolvedFailures.save(envelope);
        log.error("Needs attention: {} failed on {}-{}@{} with {}: {}",
                envelope.getFailedConsumerGroup(), envelope.getSourceTopic(), envelope.getSourcePartition(),
                envelope.getSourceOffset(), envelope.getErrorCode(), envelope.getErrorMessage());
    }

    private static boolean isFailedLedgerWrite(DlqEnvelope envelope) {
        return LedgerConsumer.GROUP_ID.equals(envelope.getFailedConsumerGroup())
                && DeadLetterPublisher.DB_ERROR.equals(envelope.getErrorCode())
                && envelope.getOriginalEvent() != null;
    }

    /** @return false if the database rejects the event itself, so replaying can never work */
    private boolean replay(DlqEnvelope envelope) {
        try {
            boolean added = ledger.append(PaymentLedger.fromEvent(envelope.getOriginalEvent()));
            log.info("Replayed {} into the ledger{}", envelope.getOriginalEvent().getIdempotencyKey(),
                    added ? "" : " (it was already there)");
            return true;
        } catch (DataIntegrityViolationException e) {
            log.warn("The ledger rejected a replayed event", e);
            return false;
        }
    }
}
