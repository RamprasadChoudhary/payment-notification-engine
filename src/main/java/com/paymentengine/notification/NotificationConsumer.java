package com.paymentengine.notification;

import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.UserContact;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * notification-cg: tells the user about payment results, refunds and disputes.
 *
 * Each message is recorded as sent only after it went out. A crash in between can therefore
 * repeat a notification, but never lose one.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationConsumer {

    public static final String GROUP_ID = "notification-cg";

    private final UserContactRepository contacts;
    private final List<NotificationSender> senders;
    private final SentNotifications sent;

    @KafkaListener(groupId = GROUP_ID, topics = "${payment-engine.topics.payment-events}")
    void onPaymentEvent(PaymentEvent event) {
        if (isIncomplete(event) || !event.getEventType().isNotifiable()) {
            return;
        }
        UserContact contact = contacts.findById(event.getUserId()).orElse(null);
        if (contact == null) {
            log.warn("No contact details for user {}, so {} was not sent",
                    event.getUserId(), event.getIdempotencyKey());
            return;
        }

        NotificationMessage message = NotificationMessage.forEvent(event);
        RuntimeException failure = null;
        for (NotificationSender sender : senders) {
            try {
                notify(sender, contact, event, message);
            } catch (RuntimeException e) {
                // Still try the other channels. The retry skips those that worked.
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void notify(NotificationSender sender, UserContact contact, PaymentEvent event,
                        NotificationMessage message) {
        String address = sender.addressOf(contact);
        if (address == null || address.isBlank()) {
            return;
        }
        if (sent.contains(event.getIdempotencyKey(), sender.channel())) {
            log.info("Skipped duplicate {} for {}", sender.channel(), event.getIdempotencyKey());
            return;
        }
        sender.send(address, message);
        sent.add(event.getIdempotencyKey(), sender.channel());
        log.info("Handled {} for {}", sender.channel(), event.getIdempotencyKey());
    }

    /** ledger-cg already moves these events to payment.dlq, so there is no need to report them twice. */
    private static boolean isIncomplete(PaymentEvent event) {
        return event.getEventType() == null || event.getUserId() == null || event.getIdempotencyKey() == null
                || event.getAmount() == null || event.getCurrency() == null || event.getPaymentId() == null;
    }
}
