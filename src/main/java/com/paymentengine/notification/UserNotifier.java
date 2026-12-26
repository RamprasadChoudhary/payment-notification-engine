package com.paymentengine.notification;

import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.UserContact;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Sends the messages for one event. Safe to call again for the same event: channels that
 * already worked are skipped.
 *
 * Each message is recorded as sent only after it went out. A crash in between can therefore
 * repeat a notification, but never lose one.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class UserNotifier {

    private final UserContactRepository contacts;
    private final List<NotificationSender> senders;
    private final SentNotifications sent;
    private final PaymentEngineProperties properties;

    /** Throws if any channel failed, after trying all of them. */
    public void notifyUser(PaymentEvent event) {
        if (isIncomplete(event) || !event.getEventType().isNotifiable()) {
            return;
        }
        // Checked on every attempt, so it also covers events replayed after a long outage.
        Duration maxAge = properties.notifications().maxAge();
        if (event.getTimestamp().isBefore(Instant.now().minus(maxAge))) {
            log.info("Skipped {} because it is older than {}", event.getIdempotencyKey(), maxAge);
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
                send(sender, contact, event, message);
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

    private void send(NotificationSender sender, UserContact contact, PaymentEvent event,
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
                || event.getAmount() == null || event.getCurrency() == null || event.getPaymentId() == null
                || event.getTimestamp() == null;
    }
}
