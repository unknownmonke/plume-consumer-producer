package org.plume.consumer.retry;

/**
 * Represents an error during processing that should be retried instead of thrown.
 */
public class RetriableException extends RuntimeException {

    public RetriableException(String message) {
        super(message);
    }
}
