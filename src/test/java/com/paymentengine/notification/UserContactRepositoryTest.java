package com.paymentengine.notification;

import com.paymentengine.EmbeddedPostgresConfig;
import com.paymentengine.model.UserContact;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import(EmbeddedPostgresConfig.class)
class UserContactRepositoryTest {

    @Autowired
    private UserContactRepository contacts;

    @Test
    void addsThenReplacesOnlyThatUser() {
        contacts.upsert("usr_1", "old@example.com", "+919876543210");
        contacts.upsert("usr_2", null, "+919876543211");
        assertThat(contacts.findById("usr_1"))
                .contains(new UserContact("usr_1", "old@example.com", "+919876543210"));

        contacts.upsert("usr_1", "new@example.com", null);

        assertThat(contacts.findById("usr_1")).contains(new UserContact("usr_1", "new@example.com", null));
        assertThat(contacts.findById("usr_2")).contains(new UserContact("usr_2", null, "+919876543211"));
    }

    @Test
    void deletingAnUnknownUserIsNotAnError() {
        contacts.deleteById("usr_missing");
        assertThat(contacts.findById("usr_missing")).isEmpty();
    }
}
