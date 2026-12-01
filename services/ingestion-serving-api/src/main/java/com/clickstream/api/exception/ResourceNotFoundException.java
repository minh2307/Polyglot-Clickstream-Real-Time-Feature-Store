package com.clickstream.api.exception;

/**
 * Thrown when a requested entity (e.g. active session) does not exist in Online Store.
 */
public class ResourceNotFoundException extends RuntimeException {

    private final String errorCode;

    public ResourceNotFoundException(String errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
