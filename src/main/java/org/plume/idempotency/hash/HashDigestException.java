package org.plume.idempotency.hash;

/**
 * Represents an error during processing that should be retried instead of thrown.
 */
public class HashDigestException extends RuntimeException {

    public HashDigestException(String message, Throwable cause) {
        super(message, cause);
    }
}
