package com.clickstream.api.exception;

/**
 * Thrown when a request body exceeds the configured maximum byte limit.
 */
public class PayloadTooLargeException extends RuntimeException {

    public PayloadTooLargeException(String message) {
        super(message);
    }
}
