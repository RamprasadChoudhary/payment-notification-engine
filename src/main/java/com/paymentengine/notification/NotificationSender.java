package com.paymentengine.notification;

import com.paymentengine.model.UserContact;

/** One way of reaching a user. Every implementation that is a Spring bean is used. */
public interface NotificationSender {

    /** Short, stable name. It is part of the key that prevents repeat sends. */
    String channel();

    /** @return the user's address on this channel, or null if they have none */
    String addressOf(UserContact contact);

    /** Throws if the message was not accepted for delivery, so that it is tried again. */
    void send(String address, NotificationMessage message);
}
