package org.plume.event;

import lombok.NonNull;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;

import static java.util.UUID.randomUUID;

/**
 * Common structure for events.
 *
 * <li> Payload : Actual data of event.
 * <li> Metadata : Metadata of event.
 * <li> Origin : Parent event if this event is a follow-up of consumption of a previous event (replay, error...).
 */
public record Event(
    @NonNull Object payload,
    @NonNull Metadata metadata,
    Event origin
) implements Serializable {

    // Initial event.
    public Event(@NonNull Object payload,
                 @NonNull Type type,
                 @NonNull Source source,
                 @NonNull Identity identity,
                 Instant timestamp,
                 String name,
                 Map<String, String> additionalProperties) {

        String uuid = randomUUID().toString();

        Metadata metadata = Metadata.with(uuid, uuid)
            .name(name)
            .timestamp(timestamp == null ? Instant.now() : timestamp)
            .type(type)
            .source(source)
            .identity(identity)
            .additionalProperties(additionalProperties)
            .build();

        this(payload, metadata, null);
    }

    // Follower with origin of event.
    public Event(@NonNull Object payload,
                 @NonNull Type type,
                 @NonNull Source source,
                 @NonNull Identity identity,
                 Instant timestamp,
                 String name,
                 Map<String, String> additionalProperties,
                 Event origin) {

        Metadata metadata = Metadata.with(
                randomUUID().toString(),
                origin.metadata().correlationId())
            .parentId(origin.metadata().uuid())
            .name(name)
            .timestamp(timestamp == null ? Instant.now() : timestamp)
            .type(type)
            .source(source)
            .identity(identity)
            .additionalProperties(additionalProperties)
            .build();

        this(payload, metadata, origin);
    }
}
