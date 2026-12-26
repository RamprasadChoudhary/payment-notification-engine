package com.paymentengine.notification;

import com.paymentengine.config.PaymentEngineProperties;
import com.paymentengine.model.UserContact;
import lombok.RequiredArgsConstructor;
import org.springframework.core.annotation.Order;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;

@Component
@Order(1)
@RequiredArgsConstructor
public class EmailSender implements NotificationSender {

    private final JavaMailSender mailSender;
    private final PaymentEngineProperties properties;

    @Override
    public String channel() {
        return "email";
    }

    @Override
    public String addressOf(UserContact contact) {
        return contact.getEmail();
    }

    @Override
    public void send(String address, NotificationMessage message) {
        SimpleMailMessage mail = new SimpleMailMessage();
        mail.setFrom(properties.notifications().emailFrom());
        mail.setTo(address);
        mail.setSubject(message.subject());
        mail.setText(message.body());
        mailSender.send(mail);
    }
}
