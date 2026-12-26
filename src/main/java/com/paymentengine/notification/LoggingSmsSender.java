package com.paymentengine.notification;

import com.paymentengine.model.UserContact;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/** Stands in for a real SMS provider until one is chosen. It only logs: no SMS is sent. */
@Slf4j
@Component
@Order(2)
public class LoggingSmsSender implements NotificationSender {

    @Override
    public String channel() {
        return "sms";
    }

    @Override
    public String addressOf(UserContact contact) {
        return contact.getPhone();
    }

    @Override
    public void send(String address, NotificationMessage message) {
        // The phone number is personal data, so only its last digits are logged.
        log.warn("No SMS provider is set up. Would have sent to ...{}: {}",
                address.substring(Math.max(0, address.length() - 4)), message.body());
    }
}
