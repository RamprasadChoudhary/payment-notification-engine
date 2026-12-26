package com.paymentengine.webhook;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;

/**
 * Receives Razorpay webhooks. ApiKeyFilter lets this path through, because Razorpay cannot send an
 * API key. The signature takes its place, so nothing may be done with a request before checking it.
 *
 * Razorpay repeats a webhook for up to 24 hours unless it gets a 2xx, and then disables it. So an
 * error status is only right for problems that a repeat can solve.
 */
@Slf4j
@RestController
@RequiredArgsConstructor
public class RazorpayWebhookController {

    public static final String PATH = "/webhooks/razorpay";
    private static final int MAX_BODY_BYTES = 256 * 1024;

    private final RazorpaySignature signature;
    private final RazorpayEventHandler handler;
    private final ObjectMapper objectMapper;

    @PostMapping(PATH)
    public void receive(@RequestHeader(name = "X-Razorpay-Signature", required = false) String receivedSignature,
                        HttpServletRequest request) throws IOException {
        // Anyone can call this, so the size is limited before anything is known about the sender.
        byte[] body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
        }
        if (!signature.isValid(body, receivedSignature)) {
            log.warn("Rejected a Razorpay webhook: missing or wrong signature");
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "The signature is missing or wrong");
        }
        JsonNode event = objectMapper.readTree(body);
        handler.handle(event);
    }
}
