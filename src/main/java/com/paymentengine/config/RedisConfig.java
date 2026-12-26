package com.paymentengine.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
public class RedisConfig {

    /**
     * Has no listeners at startup; they are added when clients connect. With one here,
     * the whole app, including ledger-cg, could not start while Redis is down.
     */
    @Bean
    RedisMessageListenerContainer redisSubscriptions(RedisConnectionFactory connectionFactory) {
        // One thread, so a payment's updates are delivered in order. Not a bean, because
        // Spring Boot would then use it as the general executor for the whole app.
        var deliveries = new ThreadPoolTaskExecutor();
        deliveries.setCorePoolSize(1);
        deliveries.setMaxPoolSize(1);
        deliveries.setDaemon(true);
        deliveries.setThreadNamePrefix("redis-message-");
        deliveries.initialize();

        var container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.setTaskExecutor(deliveries);
        // Separate, because it sleeps between attempts to reconnect.
        container.setSubscriptionExecutor(new SimpleAsyncTaskExecutor("redis-subscription-"));
        return container;
    }
}
