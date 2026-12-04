package com.clickstream.api.exception;

/**
 * Thrown when a storage dependency cannot satisfy a request.
 */
public class StorageUnavailableException extends RuntimeException {

    public StorageUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
