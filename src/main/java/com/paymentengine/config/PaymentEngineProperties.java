package com.paymentengine.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

/** Typed view of the "payment-engine" section in application.yml. */
@ConfigurationProperties("payment-engine")
public record PaymentEngineProperties(Topics topics, Partitions partitions, Retry retry,
                                      Notifications notifications, Websocket websocket) {

    public record Topics(String paymentEvents, String paymentDlq) {
    }

    public record Partitions(int paymentEvents, int paymentDlq) {
    }

    public record Retry(int maxAttempts, long initialIntervalMs, double multiplier) {
    }

    public record Notifications(String emailFrom) {
    }

    public record Websocket(List<String> allowedOrigins) {
    }
}
