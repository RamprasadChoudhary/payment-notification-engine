package com.paymentengine.webhook;

import com.fasterxml.jackson.databind.JsonNode;
import com.paymentengine.ledger.InitiatedPayment;
import com.paymentengine.ledger.LedgerRepository;
import com.paymentengine.model.PaymentEvent;
import com.paymentengine.model.PaymentEventType;
import com.paymentengine.producer.PaymentEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Turns a Razorpay event into a payment event.
 *
 * Our paymentId travels in the Razorpay payment's notes. Notes can be set in the customer's browser,
 * so they are only used to find the payment. The user comes from the ledger, and the amount must match
 * it: otherwise paying 1 rupee with another payment's ID in the notes would mark that one as paid.
 *
 * Repeated webhooks need no handling here: they get the same idempotency key, so consumers skip them.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RazorpayEventHandler {

    /** How long a payment may be missing from the ledger before it counts as unknown. */
    private static final Duration LEDGER_DELAY = Duration.ofMinutes(10);

    private final LedgerRepository ledger;
    private final PaymentEventProducer producer;

    public void handle(JsonNode event) {
        String name = event.path("event").asText();
        PaymentEventType type = typeOf(name);
        if (type == null) {
            log.debug("Ignored Razorpay event {}", name);
            return;
        }
        // Refund and dispute events contain the payment as well.
        JsonNode payment = event.path("payload").path("payment").path("entity");
        String razorpayId = payment.path("id").asText();
        String paymentId = payment.path("notes").path("paymentId").asText();
        if (paymentId.isEmpty()) {
            log.warn("Ignored {} for {}: it has no paymentId in its notes", name, razorpayId);
            return;
        }

        Instant happenedAt = Instant.ofEpochSecond(event.path("created_at").asLong());
        InitiatedPayment initiated = ledger.findInitiated(paymentId).orElse(null);
        if (initiated == null) {
            if (happenedAt.isAfter(Instant.now().minus(LEDGER_DELAY))) {
                // ledger-cg may not have written it yet. Razorpay will send the event again.
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "The payment is not known yet");
            }
            log.error("Ignored {} for {}: its paymentId is not in the ledger", name, razorpayId);
            return;
        }
        if (!matches(payment, initiated)) {
            log.error("Ignored {} for {}: its amount or currency differs from payment {}",
                    name, razorpayId, paymentId);
            return;
        }

        JsonNode subject = switch (type) {
            case PAYMENT_REFUNDED -> event.path("payload").path("refund").path("entity");
            case PAYMENT_DISPUTED -> event.path("payload").path("dispute").path("entity");
            default -> payment;
        };
        PaymentEvent result = PaymentEvent.of(paymentId, initiated.userId(), amountOf(subject),
                subject.path("currency").asText(), type, "razorpay", razorpayId, subject.path("id").asText(),
                metadataOf(payment));
        result.setTimestamp(happenedAt);
        producer.publish(result);
    }

    private static PaymentEventType typeOf(String name) {
        return switch (name) {
            case "payment.authorized" -> PaymentEventType.PAYMENT_PROCESSING;
            case "payment.captured" -> PaymentEventType.PAYMENT_SUCCESS;
            case "payment.failed" -> PaymentEventType.PAYMENT_FAILED;
            case "refund.processed" -> PaymentEventType.PAYMENT_REFUNDED;
            case "payment.dispute.created" -> PaymentEventType.PAYMENT_DISPUTED;
            default -> null;
        };
    }

    private static boolean matches(JsonNode payment, InitiatedPayment initiated) {
        return initiated.currency().equals(payment.path("currency").asText())
                && initiated.amount().compareTo(amountOf(payment)) == 0;
    }

    /** Razorpay sends whole numbers in the smallest unit: 150050 is INR 1500.50, and 295 is JPY 295. */
    private static BigDecimal amountOf(JsonNode entity) {
        int decimals = Currency.getInstance(entity.path("currency").asText()).getDefaultFractionDigits();
        return BigDecimal.valueOf(entity.path("amount").asLong(), decimals);
    }

    /** Leaves out the customer's email, phone and card details, which Razorpay also sends. */
    private static Map<String, Object> metadataOf(JsonNode payment) {
        Map<String, Object> metadata = new LinkedHashMap<>();
        for (String field : new String[]{"order_id", "method", "error_code", "error_reason"}) {
            String value = payment.path(field).asText("");
            if (!value.isEmpty() && !payment.path(field).isNull()) {
                metadata.put(field, value);
            }
        }
        return metadata;
    }
}
