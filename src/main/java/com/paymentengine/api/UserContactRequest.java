package com.paymentengine.api;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/** Body of PUT /api/users/{userId}/contact. Leaving a field out removes what was saved for it. */
public record UserContactRequest(
        @Email(regexp = ".+@.+\\..+") @Size(max = 255) String email,
        @Pattern(regexp = "\\+[1-9][0-9]{7,14}",
                message = "must be in international format, e.g. +919876543210") String phone) {
}
