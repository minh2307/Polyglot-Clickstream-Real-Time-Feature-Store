package com.clickstream.api.exception;

import com.clickstream.api.dto.IngestionResponses.FieldErrorDetail;
import java.util.List;

/**
 * Thrown when an incoming event envelope or payload violates business or schema rules.
 */
public class EventValidationException extends RuntimeException {

    private final String errorCode;
    private final List<FieldErrorDetail> fieldErrors;

    public EventValidationException(String errorCode, String message, List<FieldErrorDetail> fieldErrors) {
        super(message);
        this.errorCode = errorCode;
        this.fieldErrors = fieldErrors == null ? List.of() : List.copyOf(fieldErrors);
    }

    public EventValidationException(String errorCode, String message) {
        this(errorCode, message, List.of());
    }

    public String getErrorCode() {
        return errorCode;
    }

    public List<FieldErrorDetail> getFieldErrors() {
        return fieldErrors;
    }
}
