package com.paymentengine.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Typed view of the "payment-engine" section in application.yml. */
@ConfigurationProperties("payment-engine")
public record PaymentEngineProperties(Topics topics, Partitions partitions, Retry retry,
                                      Notifications notifications, Websocket websocket,
                                      Map<String, String> apiKeys) {

    /** apiKeys maps a client name to its key. Missing means that no client may call the API. */
    public PaymentEngineProperties {
        apiKeys = apiKeys == null ? Map.of() : Map.copyOf(apiKeys);
    }

    public record Topics(String paymentEvents, String paymentDlq) {
    }

    public record Partitions(int paymentEvents, int paymentDlq) {
    }

    public record Retry(int maxAttempts, long initialIntervalMs, double multiplier) {
    }

    /** Events older than maxAge are not notified. */
    public record Notifications(String emailFrom, Duration maxAge) {
    }

    public record Websocket(List<String> allowedOrigins) {
    }
}
