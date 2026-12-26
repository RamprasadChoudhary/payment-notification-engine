package com.paymentengine.reconciliation;

import com.paymentengine.dlq.DeadLetterPublisher;
import com.paymentengine.ledger.LedgerConsumer;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.DlqEnvelope;
import com.paymentengine.model.PaymentLedger;
import com.paymentengine.notification.NotificationConsumer;
import com.paymentengine.notification.UserNotifier;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

/**
 * reconciliation-cg: repairs what it can from payment.dlq and records the rest for a person.
 *
 * Ledger writes that failed because of the database are written to the ledger directly.
 * Republishing them to payment.events would make every other consumer group see them again.
 * Notifications that failed for the same reason are sent again, skipping channels that already worked.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReconciliationConsumer {

    private final LedgerRepository ledger;
    private final UserNotifier notifier;
    private final UnresolvedFailureRepository unresolvedFailures;

    @KafkaListener(
            groupId = "reconciliation-cg",
            topics = "${payment-engine.topics.payment-dlq}",
            containerFactory = "reconciliationContainerFactory",
            properties = "spring.json.value.default.type=com.paymentengine.model.DlqEnvelope")
    void onDeadLetter(DlqEnvelope envelope) {
        if (isTemporaryFailure(envelope) && replay(envelope)) {
            return;
        }
        unresolvedFailures.save(envelope);
        log.error("Needs attention: {} failed on {}-{}@{} with {}: {}",
                envelope.getFailedConsumerGroup(), envelope.getSourceTopic(), envelope.getSourcePartition(),
                envelope.getSourceOffset(), envelope.getErrorCode(), envelope.getErrorMessage());
    }

    private static boolean isTemporaryFailure(DlqEnvelope envelope) {
        return DeadLetterPublisher.DB_ERROR.equals(envelope.getErrorCode()) && envelope.getOriginalEvent() != null;
    }

    /** @return false if replaying is not possible, so a person has to look at it */
    private boolean replay(DlqEnvelope envelope) {
        if (envelope.getFailedConsumerGroup() == null) {
            return false;
        }
        return switch (envelope.getFailedConsumerGroup()) {
            case LedgerConsumer.GROUP_ID -> replayLedgerWrite(envelope);
            case NotificationConsumer.GROUP_ID -> replayNotification(envelope);
            default -> false;
        };
    }

    private boolean replayNotification(DlqEnvelope envelope) {
        try {
            notifier.notifyUser(envelope.getOriginalEvent());
            log.info("Replayed the notification for {}", envelope.getOriginalEvent().getIdempotencyKey());
            return true;
        } catch (DataAccessException | TransactionException e) {
            // Still down. Throwing makes the error handler wait and try again.
            throw e;
        } catch (RuntimeException e) {
            // The mail server or SMS provider failed. Waiting for it would hold up ledger repairs.
            log.warn("Could not send a replayed notification", e);
            return false;
        }
    }

    private boolean replayLedgerWrite(DlqEnvelope envelope) {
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
