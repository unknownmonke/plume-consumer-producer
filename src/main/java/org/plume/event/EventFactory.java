package org.plume.event;

import lombok.NonNull;
import org.plume.serialization.EventDeserializationException;

import java.time.Instant;
import java.util.Map;

public class EventFactory {

    private static final Source source = new Source("plume", "plume-consumer-producer", "plume-internal-producer");
    private static final Identity identity = new Identity("plume-internal");


    public static Event buildInitial(@NonNull Object payload,
                                     @NonNull Source source,
                                     @NonNull Identity identity,
                                     Instant timestamp,
                                     String name,
                                     Map<String, String> additionalProperties) {
        return new Event(payload, Type.INITIAL, source, identity, timestamp, name, additionalProperties);
    }

    /**
     * Builds a follow-up event for ignored, error or replay events.
     */
    public static Event buildFollowup(Object payload, Type type, String name, Event origin) {
        return new Event(
            payload,
            type,
            source,
            identity,
            Instant.now(),
            name,
            origin.metadata().additionalProperties(),
            origin
        );
    }

    public static Event buildDeserializationError(String message, Exception e, byte[] originalEvent) {
        return new Event(
            new EventDeserializationException(message, e, new String(originalEvent)),
            Type.ERROR,
            source,
            identity,
            Instant.now(),
            "event-consumer-deserialization-error",
            null
        );
    }
}
