package com.paymentengine.notification;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Remembers in Redis what has been sent, so a redelivered event does not notify the user twice.
 * Kept per channel, so that retrying a failed SMS does not repeat the email.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SentNotifications {

    /** Kafka keeps messages for 7 days by default, so nothing can be redelivered after that. */
    private static final Duration KEEP_FOR = Duration.ofDays(7);

    private final StringRedisTemplate redis;

    /** Throws if Redis is down. The event is then retried rather than risking a repeat. */
    public boolean contains(String idempotencyKey, String channel) {
        return Boolean.TRUE.equals(redis.hasKey(key(idempotencyKey, channel)));
    }

    /** Never throws: the message is already out, and failing here would only cause it to be sent again. */
    public void add(String idempotencyKey, String channel) {
        try {
            redis.opsForValue().set(key(idempotencyKey, channel), "1", KEEP_FOR);
        } catch (DataAccessException e) {
            log.error("Sent {} for {} but could not record it, so a redelivery would repeat it",
                    channel, idempotencyKey, e);
        }
    }

    private static String key(String idempotencyKey, String channel) {
        return "notification-sent:" + channel + ":" + idempotencyKey;
    }
}
