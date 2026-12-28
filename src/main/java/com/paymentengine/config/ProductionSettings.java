package com.paymentengine.config;

import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Profiles;

/**
 * Stops the app at startup, naming every missing setting, if application-prod.yml is not fully
 * configured. Spring Boot would otherwise use the text "${EMAIL_FROM}" itself as the value.
 */
public class ProductionSettings implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    static final String[] REQUIRED = {
            "KAFKA_BOOTSTRAP_SERVERS",
            "DATABASE_JDBC_URL", "DATABASE_USERNAME", "DATABASE_PASSWORD",
            "REDIS_HOST",
            "MAIL_HOST", "MAIL_USERNAME", "MAIL_PASSWORD",
            "EMAIL_FROM", "ALERT_EMAIL_TO"};

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        if (context.getEnvironment().acceptsProfiles(Profiles.of("prod"))) {
            context.getEnvironment().setRequiredProperties(REQUIRED);
        }
    }
}
