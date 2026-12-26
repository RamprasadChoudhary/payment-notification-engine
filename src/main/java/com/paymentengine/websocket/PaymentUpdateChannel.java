package com.paymentengine.websocket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Carries updates between app instances over Redis pub/sub, one channel per payment. Kafka gives each
 * event to a single instance, but the client may be connected to any of them.
 */
@Component
@RequiredArgsConstructor
public class PaymentUpdateChannel {

    private final StringRedisTemplate redis;
    private final RedisMessageListenerContainer subscriptions;
    private final ObjectMapper objectMapper;

    public void publish(PaymentUpdate update) {
        redis.convertAndSend(channel(update.paymentId()).getTopic(), toJson(update));
    }

    /**
     * Throws if Redis is down. Synchronized with unsubscribe, so that the last client leaving a
     * payment cannot cancel the Redis subscription of one that is just joining.
     */
    public synchronized void subscribe(String paymentId, MessageListener listener) {
        subscriptions.addMessageListener(listener, channel(paymentId));
    }

    public synchronized void unsubscribe(MessageListener listener) {
        subscriptions.removeMessageListener(listener);
    }

    String toJson(PaymentUpdate update) {
        try {
            return objectMapper.writeValueAsString(update);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Payment update cannot be written as JSON", e);
        }
    }

    private static ChannelTopic channel(String paymentId) {
        return ChannelTopic.of("payment-updates:" + paymentId);
    }
}
