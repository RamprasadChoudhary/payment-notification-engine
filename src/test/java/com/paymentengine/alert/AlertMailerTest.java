package com.paymentengine.alert;

import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.config.PaymentEngineProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/** Without a surrounding test transaction, because commit and rollback are what matters here. */
@DataJpaTest(properties = "payment-engine.alerts.email-to=team@example.com")
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@EnableConfigurationProperties(PaymentEngineProperties.class)
@Import({EmbeddedPostgresConfig.class, AlertMailer.class})
class AlertMailerTest {

    @Autowired
    private AlertMailer alerts;

    @Autowired
    private JdbcClient jdbcClient;

    @MockBean
    private JavaMailSender mailSender;

    @BeforeEach
    void emptyTables() {
        jdbcClient.sql("TRUNCATE duplicate_payment, unresolved_failure").update();
    }

    @Test
    void sendsOneSummaryAndDoesNotRepeatIt() {
        addDoublePayment(1);
        addFailure(1, "notification-cg", "PROCESSING_ERROR");
        addFailure(2, "notification-cg", "PROCESSING_ERROR");
        addFailure(3, "ledger-cg", "DESERIALIZATION_ERROR");

        alerts.sendNewAlerts();
        alerts.sendNewAlerts();

        SimpleMailMessage mail = sentMail();
        assertThat(mail.getTo()).containsExactly("team@example.com");
        assertThat(mail.getSubject()).contains("1 double payment(s), 3 failed event(s)");
        assertThat(mail.getText())
                .contains("INR 1500.5, razorpay transaction txn_1 (pay_1)")
                .contains("ledger-cg, DESERIALIZATION_ERROR: 1", "notification-cg, PROCESSING_ERROR: 2")
                .doesNotContain("usr_secret", "secret@example.com");
    }

    @Test
    void staysQuietWhenThereIsNothingNew() {
        alerts.sendNewAlerts();

        verifyNoInteractions(mailSender);
    }

    @Test
    void triesAgainWhenTheMailServerWasDown() {
        addDoublePayment(1);
        doThrow(new MailSendException("down")).doNothing().when(mailSender).send(any(SimpleMailMessage.class));

        assertThatThrownBy(alerts::sendNewAlerts).isInstanceOf(MailSendException.class);
        addDoublePayment(2);
        alerts.sendNewAlerts();
        alerts.sendNewAlerts();

        ArgumentCaptor<SimpleMailMessage> mails = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, times(2)).send(mails.capture());
        assertThat(mails.getValue().getText()).contains("txn_1", "txn_2");
    }

    @Test
    void shortensLongLists() {
        for (int i = 1; i <= 25; i++) {
            addDoublePayment(i);
        }

        alerts.sendNewAlerts();

        assertThat(sentMail().getText().lines().filter(line -> line.contains("transaction txn_"))).hasSize(20);
        assertThat(sentMail().getText()).contains("and 5 more");
    }

    @Test
    void twoInstancesDoNotBothReportTheSame() {
        addDoublePayment(1);
        doAnswer(call -> {
            Thread.sleep(500);
            return null;
        }).when(mailSender).send(any(SimpleMailMessage.class));

        CompletableFuture.allOf(CompletableFuture.runAsync(alerts::sendNewAlerts),
                CompletableFuture.runAsync(alerts::sendNewAlerts)).join();

        sentMail();
    }

    private SimpleMailMessage sentMail() {
        ArgumentCaptor<SimpleMailMessage> mail = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender).send(mail.capture());
        return mail.getValue();
    }

    private void addDoublePayment(int number) {
        jdbcClient.sql("""
                        INSERT INTO duplicate_payment (payment_id, user_id, amount, currency, gateway, gateway_txn_id,
                            first_gateway_txn_id, event_timestamp, recorded_at)
                        VALUES (?, 'usr_secret', 1500.50, 'INR', 'razorpay', ?, 'txn_0', now(), now())""")
                .param("pay_" + number).param("txn_" + number).update();
    }

    private void addFailure(int offset, String group, String errorCode) {
        jdbcClient.sql("""
                        INSERT INTO unresolved_failure (source_topic, source_partition, source_offset,
                            failed_consumer_group, error_code, envelope, recorded_at)
                        VALUES ('t', 0, ?, ?, ?, 'mail to secret@example.com failed', now())""")
                .param(offset).param(group).param(errorCode).update();
    }
}
