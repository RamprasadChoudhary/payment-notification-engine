package com.paymentengine.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentengine.webhook.RazorpayWebhookController;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;

/**
 * Lets a request through only if it has a known key in the X-API-Key header. Covers every path,
 * including WebSocket handshakes, so a new endpoint is protected without extra setup. The one
 * exception is the Razorpay webhook, which checks a signature instead.
 */
@Slf4j
@Component
public class ApiKeyFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-API-Key";
    private static final int MIN_KEY_LENGTH = 32;

    private final List<byte[]> keys;
    private final ObjectMapper objectMapper;

    public ApiKeyFilter(PaymentEngineProperties properties, ObjectMapper objectMapper) {
        Map<String, String> configured = properties.apiKeys();
        configured.forEach((client, key) -> {
            // Also catches an empty value, which would otherwise match an empty header.
            if (key == null || key.strip().length() < MIN_KEY_LENGTH) {
                throw new IllegalStateException("The API key for '%s' must have at least %d characters"
                        .formatted(client, MIN_KEY_LENGTH));
            }
        });
        if (configured.isEmpty()) {
            log.warn("No API keys are configured, so every request will be rejected. See the README.");
        } else {
            log.info("API keys are configured for: {}", configured.keySet());
        }
        this.keys = configured.values().stream()
                .map(key -> key.strip().getBytes(StandardCharsets.UTF_8))
                .toList();
        this.objectMapper = objectMapper;
    }

    /** Compares the raw path, so no other spelling of a path can slip through as the webhook. */
    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return request.getRequestURI().equals(request.getContextPath() + RazorpayWebhookController.PATH);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        if (isKnown(request.getHeader(HEADER))) {
            chain.doFilter(request, response);
            return;
        }
        log.warn("Rejected {} {}: missing or unknown API key", request.getMethod(), request.getRequestURI());
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED,
                "Send a valid API key in the " + HEADER + " header");
        response.setStatus(HttpStatus.UNAUTHORIZED.value());
        response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "ApiKey");
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        response.getOutputStream().write(objectMapper.writeValueAsBytes(problem));
    }

    private boolean isKnown(String candidate) {
        if (candidate == null) {
            return false;
        }
        byte[] bytes = candidate.getBytes(StandardCharsets.UTF_8);
        boolean known = false;
        for (byte[] key : keys) {
            // Takes the same time wherever the first difference is, so timing doesn't help guess a key.
            known |= MessageDigest.isEqual(key, bytes);
        }
        return known;
    }
}
