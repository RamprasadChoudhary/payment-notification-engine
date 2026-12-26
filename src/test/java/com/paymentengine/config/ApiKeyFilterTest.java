package com.paymentengine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApiKeyFilterTest {

    private static final String OLD_KEY = "old-key-0123456789-0123456789-0123";
    private static final String NEW_KEY = "new-key-0123456789-0123456789-0123";

    @Test
    void acceptsEveryConfiguredKeyAndNothingElse() throws Exception {
        ApiKeyFilter filter = filter(Map.of("backend", OLD_KEY, "backend-new", NEW_KEY));

        assertThat(statusFor(filter, OLD_KEY)).isEqualTo(200);
        assertThat(statusFor(filter, NEW_KEY)).isEqualTo(200);
        assertThat(statusFor(filter, null)).isEqualTo(401);
        assertThat(statusFor(filter, "")).isEqualTo(401);
        assertThat(statusFor(filter, OLD_KEY + "x")).isEqualTo(401);
        assertThat(statusFor(filter, "backend")).isEqualTo(401);
    }

    @Test
    void rejectsEverythingWhenNoKeyIsConfigured() throws Exception {
        ApiKeyFilter filter = filter(null);

        assertThat(statusFor(filter, null)).isEqualTo(401);
        assertThat(statusFor(filter, "")).isEqualTo(401);
        assertThat(statusFor(filter, OLD_KEY)).isEqualTo(401);
    }

    @Test
    void refusesToStartWithAShortKeyWithoutRevealingIt() {
        assertThatThrownBy(() -> filter(Map.of("backend", "")))
                .hasMessageContaining("'backend'");
        assertThatThrownBy(() -> filter(Map.of("backend", "hunter2")))
                .hasMessageContaining("'backend'")
                .hasMessageNotContaining("hunter2");
    }

    private static ApiKeyFilter filter(Map<String, String> keys) {
        return new ApiKeyFilter(new PaymentEngineProperties(null, null, null, null, null, keys), new ObjectMapper());
    }

    private static int statusFor(ApiKeyFilter filter, String key) throws Exception {
        var request = new MockHttpServletRequest("GET", "/anything");
        if (key != null) {
            request.addHeader(ApiKeyFilter.HEADER, key);
        }
        var response = new MockHttpServletResponse();
        var chain = new MockFilterChain();
        filter.doFilter(request, response, chain);
        // The request must reach the app exactly when it is accepted.
        assertThat(chain.getRequest() != null).isEqualTo(response.getStatus() == 200);
        return response.getStatus();
    }
}
