package com.paymentengine.api;

import com.paymentengine.model.PaymentEventType;
import jakarta.validation.Constraint;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;
import jakarta.validation.Payload;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Rules that depend on the event type. Each error is reported under the field the client has to fix. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Constraint(validatedBy = ValidEventRequest.Validator.class)
@interface ValidEventRequest {

    String message() default "is not valid";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};

    class Validator implements ConstraintValidator<ValidEventRequest, PaymentEventRequest> {

        @Override
        public boolean isValid(PaymentEventRequest request, ConstraintValidatorContext context) {
            PaymentEventType type = request.eventType();
            if (type == PaymentEventType.PAYMENT_INITIATED) {
                return reject(context, "eventType", "PAYMENT_INITIATED is only created by POST /api/payments");
            }
            if (type != null && type.isRepeatable()
                    && (request.referenceId() == null || request.referenceId().isBlank())) {
                return reject(context, "referenceId", "is required for refunds and disputes");
            }
            return true;
        }

        private static boolean reject(ConstraintValidatorContext context, String field, String message) {
            context.disableDefaultConstraintViolation();
            context.buildConstraintViolationWithTemplate(message).addPropertyNode(field).addConstraintViolation();
            return false;
        }
    }
}
