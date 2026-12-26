package com.paymentengine.notification;

import com.paymentengine.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** notification-cg: tells the user about payment results, refunds and disputes. */
@Component
@RequiredArgsConstructor
public class NotificationConsumer {

    public static final String GROUP_ID = "notification-cg";

    private final UserNotifier notifier;

    @KafkaListener(groupId = GROUP_ID, topics = "${payment-engine.topics.payment-events}")
    void onPaymentEvent(PaymentEvent event) {
        notifier.notifyUser(event);
    }
}
