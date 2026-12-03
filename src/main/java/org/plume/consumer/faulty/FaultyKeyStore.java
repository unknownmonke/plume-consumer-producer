package org.plume.consumer.faulty;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.util.Optional;

import static org.plume.event.EventHeaders.GROUP_ID;
import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;

/**
 * Interface for storing and retrieving faulty keys for events in error, mainly events that should be replayed.
 *
 * <p> This allows to check whether a specific event has already been in error, replayed, or reached maximum replay attempts.
 *
 * <p> Clients can implement this interface to provide their own storage mechanism.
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
     * Creates a new faulty key with a given status.
     */
    void create(ConsumerRecord<String, Event> consumerRecord, String groupId, FaultyKey.Status status, String statusLabel);

    /**
     * Keys are immutable. Create an identical key with updated status.
     * If no key exists, create a new key.
     */
    void upsertStatus(ConsumerRecord<String, Event> consumerRecord, String groupId, FaultyKey.Status status, String statusLabel);

    /**
     * Checks if the given consumer record matches a faulty key based on key, topic, hash and groupId.
     */
    default boolean equals(FaultyKey faultyKey, ConsumerRecord<String, Event> consumerRecord) {
        String groupId = new String(consumerRecord.headers().lastHeader(GROUP_ID).value());
        String hash = new String(consumerRecord.headers().lastHeader(IDEMPOTENCY_KEY).value());

        return faultyKey.key().equals(consumerRecord.key())
            && faultyKey.topic().equals(consumerRecord.topic())
            && faultyKey.hash().equals(hash)
            && faultyKey.groupId().equals(groupId);
    }
}
