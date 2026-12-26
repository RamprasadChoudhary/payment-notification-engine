package com.paymentengine.notification;

import com.paymentengine.model.UserContact;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

public interface UserContactRepository extends JpaRepository<UserContact, String> {

    /** One statement, so two requests for the same new user cannot fail on the primary key. */
    @Transactional
    @Modifying(clearAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO user_contact (user_id, email, phone) VALUES (:userId, :email, :phone)
            ON CONFLICT (user_id) DO UPDATE SET email = EXCLUDED.email, phone = EXCLUDED.phone
            """)
    void upsert(String userId, String email, String phone);
}
