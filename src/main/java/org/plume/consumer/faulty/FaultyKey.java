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
 *     <li> Failure during deserialization.
 *     <li> Failure during processing without a {@link org.plume.consumer.retry.RetriableException RetriableException}.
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
    Event event, // Source event that will be replayed.
    String eventString, // String representation when dealing with deserialization / schema validation errors (cannot be cast to POJO).
    String hash,
    Status status,
    String statusLabel,
    Instant createdAt,
    Instant updatedAt,
    int replayCount) {

    // Creation of an initial key with current timestamp and zero replay count.
    public static FaultyKey initial(String key, String topic, String groupId, Event event, String eventString,
                                    String hash, Status status, String statusLabel) {
        return new FaultyKey(randomUUID().toString(),
            key, topic, groupId, event, eventString, hash, status, statusLabel,
            Instant.now(), null, 0);
    }

    public enum Status {
        DESERIALIZATION_FAIL,
        PROCESS_FAIL,
        REPLAY_REQUESTED,
        REPLAY_OK,
        REPLAY_KO,
    }
}
