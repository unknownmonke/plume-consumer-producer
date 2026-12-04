package org.plume.consumer.faulty;

import org.plume.event.Event;

import java.time.Instant;

import static java.util.UUID.randomUUID;

/**
 * Encapsulates an event for error and replay lifecycles.
 * Events can be in error or in the replay loop.
 *
 * <p> Categorizes events with a status representing either :
 *
 * <ul>
 *     <li> The source of error (schema validation, deserialization, processing).
 *     <li> The status within the replay loop (requested / replaying, replay successful, max replays exceeded).
 * </ul>
 *
 * <p> Also tracks replay count and timestamps.
 */
public record FaultyKey(
    String uuid,
    String key,
    String topic,
    String groupId,
    Event event,
    String hash,
    Status status,
    String statusLabel,
    Instant createdAt,
    Instant updatedAt,
    int replayCount) {

    // Creation of an initial key with current timestamp and zero replay count.
    public static FaultyKey initial(String key, String topic, String groupId, Event event,
                                    String hash, Status status, String statusLabel) {
        return new FaultyKey(randomUUID().toString(),
            key, topic, groupId, event, hash, status, statusLabel,
            Instant.now(), null, 0);
    }

    public enum Status {
        SCHEMA_FAIL,
        SERDE_FAIL,
        PROCESS_FAIL,
        REPLAY_REQUESTED,
        REPLAY_OK,
        REPLAY_KO,
    }
}
