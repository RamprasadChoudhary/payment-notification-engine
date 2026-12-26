package com.paymentengine.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Where to reach a user. A missing email or phone means that channel is not used. */
@Entity
@Table(name = "user_contact")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserContact {

    @Id
    @Column(name = "user_id", length = 100)
    private String userId;

    @Column(name = "email")
    private String email;

    /** In international format, e.g. "+919876543210". */
    @Column(name = "phone", length = 20)
    private String phone;
}
