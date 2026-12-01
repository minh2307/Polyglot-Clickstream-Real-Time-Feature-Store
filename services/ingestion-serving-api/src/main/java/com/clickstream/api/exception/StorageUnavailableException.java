package com.clickstream.api.exception;

/**
 * Thrown when MongoDB cannot durably acknowledge a write within bounded timeout.
 */
public class StorageUnavailableException extends RuntimeException {

    public StorageUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
