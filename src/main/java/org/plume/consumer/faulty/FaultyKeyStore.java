package org.plume.consumer.faulty;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.util.Optional;

import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;

/**
 * Interface for storing and retrieving faulty keys for events in error, mainly events that should be replayed.
 *
 * <p> This allows to check whether a specific event has already been in error, replayed, or reached maximum replay attempts.
 *
 * <p> Clients can implement this interface to provide their own storage mechanism.
 *
 * <p> <b>Operations are not idempotent</b> : duplicate keys will be added to preserve strict history of events.
 */
public interface FaultyKeyStore {

    /**
     * Checks if a faulty key exists for the given consumer record.
     * Finds by key, topic, hash and groupId.
     */
    boolean exists(ConsumerRecord<String, Event> consumerRecord);

    /**
     * Finds by key, topic, hash and groupId.
     */
    Optional<FaultyKey> find(ConsumerRecord<String, Event> consumerRecord);

    /**
     * Checks if a record has exceeded max replay count, if a key exists.
     */
    boolean hasExceededMaxReplay(ConsumerRecord<String, Event> consumerRecord, int maxReplayPerMessage);

    /**
     * Appends a new faulty key with a given status. Not idempotent.
     */
    void append(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel);

    /**
     * Appends a new faulty key with a given status and string-serialized event. Not idempotent.
     */
    void append(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel, String eventString);

    /**
     * Keys are immutable. Creates an identical key with updated status.
     * Not idempotent.
     */
    void upsertStatus(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel);

    /**
     * Checks if the given consumer record matches a faulty key based on key, topic and hash.
     */
    default boolean equals(FaultyKey faultyKey, ConsumerRecord<String, Event> consumerRecord) {
        String hash = new String(consumerRecord.headers().lastHeader(IDEMPOTENCY_KEY).value());

        return faultyKey.key().equals(consumerRecord.key())
            && faultyKey.topic().equals(consumerRecord.topic())
            && faultyKey.hash().equals(hash);
    }
}
