package org.plume.consumer.processing;

/**
 * Thrown by consumer when an event is irrelevant or unrelated to functional use cases.
 */
public class EventIgnoredException extends RuntimeException {

    public EventIgnoredException(String message) {
        super(message);
    }
}
