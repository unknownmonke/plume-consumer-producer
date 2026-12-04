package org.plume.event;

import lombok.NonNull;
import org.plume.serialization.EventDeserializationException;

import java.time.Instant;
import java.util.Map;

public class EventFactory {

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
    public static Event buildFollowup(Event origin, Type type, String name, String message) {
        return new Event(
            message,
            type,
            origin.metadata().source(),
            origin.metadata().identity(),
            Instant.now(),
            name,
            origin.metadata().additionalProperties(),
            origin
        );
    }

    public static Event buildErrorEvent(String message, Exception e, byte[] originalEvent) {
        return new Event(
            new EventDeserializationException(message, e, new String(originalEvent)),
            Type.ERROR,
            new Source("system", "plume"),
            new Identity("plume"),
            Instant.now(),
            null,
            null
        );
    }
}
