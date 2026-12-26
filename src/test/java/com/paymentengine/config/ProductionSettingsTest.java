package com.paymentengine.config;

import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.env.MissingRequiredPropertiesException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.mock.env.MockEnvironment;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductionSettingsTest {

    @Test
    void namesEveryMissingSettingInProduction() {
        MockEnvironment environment = new MockEnvironment().withProperty("REDIS_HOST", "redis");
        environment.setActiveProfiles("prod");

        assertThatThrownBy(() -> start(environment))
                .isInstanceOf(MissingRequiredPropertiesException.class)
                .hasMessageContaining("DATABASE_PASSWORD")
                .hasMessageContaining("EMAIL_FROM")
                .hasMessageNotContaining("REDIS_HOST");
    }

    @Test
    void needsNothingLocally() {
        assertThatCode(() -> start(new MockEnvironment())).doesNotThrowAnyException();
    }

    @Test
    void requiresExactlyTheSettingsWithoutADefault() throws Exception {
        String yaml = new ClassPathResource("application-prod.yml").getContentAsString(StandardCharsets.UTF_8);
        assertThat(Pattern.compile("\\$\\{([A-Z_]+)}").matcher(yaml).results().map(match -> match.group(1)))
                .containsExactlyInAnyOrder(ProductionSettings.REQUIRED);
    }

    private static void start(MockEnvironment environment) {
        try (var context = new GenericApplicationContext()) {
            context.setEnvironment(environment);
            new ProductionSettings().initialize(context);
            context.refresh();
        }
    }
}
