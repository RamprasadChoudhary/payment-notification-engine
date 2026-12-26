package com.paymentengine.webhook;

import com.paymentengine.config.PaymentEngineProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/** Checks that a webhook really comes from Razorpay: a hex HMAC-SHA256 of the exact request body. */
@Slf4j
@Component
public class RazorpaySignature {

    private static final String ALGORITHM = "HmacSHA256";
    private static final int MIN_SECRET_LENGTH = 32;

    private final List<SecretKeySpec> secrets;

    public RazorpaySignature(PaymentEngineProperties properties) {
        List<String> configured = properties.razorpay().webhookSecrets();
        if (configured.stream().anyMatch(secret -> secret.strip().length() < MIN_SECRET_LENGTH)) {
            throw new IllegalStateException("Every Razorpay webhook secret must have at least %d characters"
                    .formatted(MIN_SECRET_LENGTH));
        }
        if (configured.isEmpty()) {
            log.warn("No Razorpay webhook secret is configured, so every webhook will be rejected. See the README.");
        }
        this.secrets = configured.stream()
                .map(secret -> new SecretKeySpec(secret.strip().getBytes(StandardCharsets.UTF_8), ALGORITHM))
                .toList();
    }

    public boolean isValid(byte[] body, String signature) {
        if (signature == null) {
            return false;
        }
        byte[] received = signature.getBytes(StandardCharsets.UTF_8);
        boolean valid = false;
        for (SecretKeySpec secret : secrets) {
            valid |= MessageDigest.isEqual(sign(body, secret).getBytes(StandardCharsets.UTF_8), received);
        }
        return valid;
    }

    private static String sign(byte[] body, SecretKeySpec secret) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(secret);
            return HexFormat.of().formatHex(mac.doFinal(body));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot compute " + ALGORITHM, e);
        }
    }
}
