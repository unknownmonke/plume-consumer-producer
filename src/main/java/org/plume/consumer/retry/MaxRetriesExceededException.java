package org.plume.consumer.retry;

public class MaxRetriesExceededException extends RuntimeException {

    public MaxRetriesExceededException(String message) {
        super(message);
    }
}
