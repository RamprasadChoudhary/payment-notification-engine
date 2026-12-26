package com.paymentengine.api;

import com.paymentengine.model.UserContact;
import com.paymentengine.notification.UserContactRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Lets the service that owns the user data tell this app where to send notifications. */
@RestController
@RequestMapping("/api/users/{userId:.{1,100}}/contact")
@RequiredArgsConstructor
public class UserContactController {

    private final UserContactRepository contacts;

    /** Returns what is now saved, so a caller can see if a field was removed. */
    @PutMapping
    public UserContact save(@PathVariable String userId, @Valid @RequestBody UserContactRequest request) {
        if (request.email() == null && request.phone() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Give an email, a phone number or both. To remove a contact, use DELETE.");
        }
        contacts.upsert(userId, request.email(), request.phone());
        return new UserContact(userId, request.email(), request.phone());
    }

    /** Also succeeds if there is nothing to delete, so it is safe to retry. */
    @DeleteMapping
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable String userId) {
        contacts.deleteById(userId);
    }
}
