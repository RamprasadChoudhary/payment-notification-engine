package com.paymentengine.alert;

import com.paymentengine.config.PaymentEngineProperties;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Emails a person about new double payments and failed events. One email covers everything since the
 * last one, so an outage does not cause a flood.
 *
 * Rows are marked and the email is sent in one transaction. If sending fails, the marks are undone and
 * the next run tries again. The marks also lock the rows, so two app instances cannot both report them.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AlertMailer {

    private static final int MAX_LISTED = 20;

    private record DoublePayment(String paymentId, BigDecimal amount, String currency, String gateway,
                                 String gatewayTxnId) {
    }

    private record Failure(String failedConsumerGroup, String errorCode) {
    }

    private final JdbcClient jdbcClient;
    private final JavaMailSender mailSender;
    private final PaymentEngineProperties properties;

    @Scheduled(initialDelayString = "PT1M", fixedDelayString = "${payment-engine.alerts.interval}")
    @Transactional
    public void sendNewAlerts() {
        String recipient = properties.alerts().emailTo();
        if (recipient == null || recipient.isBlank()) {
            return;
        }
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        List<DoublePayment> doublePayments = jdbcClient.sql("""
                        UPDATE duplicate_payment SET alerted_at = :now WHERE alerted_at IS NULL
                        RETURNING payment_id, amount, currency, gateway, gateway_txn_id""")
                .param("now", now).query(DoublePayment.class).list();
        List<Failure> failures = jdbcClient.sql("""
                        UPDATE unresolved_failure SET alerted_at = :now WHERE alerted_at IS NULL
                        RETURNING failed_consumer_group, error_code""")
                .param("now", now).query(Failure.class).list();
        if (doublePayments.isEmpty() && failures.isEmpty()) {
            return;
        }

        SimpleMailMessage mail = new SimpleMailMessage();
        mail.setFrom(properties.notifications().emailFrom());
        mail.setTo(recipient);
        mail.setSubject("Payment engine needs attention: %d double payment(s), %d failed event(s)"
                .formatted(doublePayments.size(), failures.size()));
        mail.setText(describe(doublePayments, failures));
        mailSender.send(mail);
        log.info("Sent an alert about {} double payment(s) and {} failed event(s)",
                doublePayments.size(), failures.size());
    }

    /** Leaves out user IDs and error texts, which can contain personal data such as an email address. */
    private static String describe(List<DoublePayment> doublePayments, List<Failure> failures) {
        StringBuilder text = new StringBuilder();
        if (!doublePayments.isEmpty()) {
            text.append("DOUBLE PAYMENTS: these customers paid twice. Refund the transaction shown.\n\n");
            doublePayments.stream().limit(MAX_LISTED).forEach(payment -> text.append("- %s %s, %s transaction %s (%s)\n"
                    .formatted(payment.currency(), payment.amount().stripTrailingZeros().toPlainString(),
                            payment.gateway(), payment.gatewayTxnId(), payment.paymentId())));
            if (doublePayments.size() > MAX_LISTED) {
                text.append("- and %d more\n".formatted(doublePayments.size() - MAX_LISTED));
            }
            text.append("\nAll of them are in the table duplicate_payment.\n\n");
        }
        if (!failures.isEmpty()) {
            text.append("FAILED EVENTS: these could not be processed or repaired automatically.\n\n");
            Map<String, Long> counts = failures.stream().collect(Collectors.groupingBy(
                    failure -> failure.failedConsumerGroup() + ", " + failure.errorCode(),
                    TreeMap::new, Collectors.counting()));
            counts.forEach((kind, count) -> text.append("- %s: %d\n".formatted(kind, count)));
            text.append("\nThe details are in the table unresolved_failure.\n\n");
        }
        return text.append("The README explains how to look them up. You will not be reminded about these again.\n")
                .toString();
    }
}
