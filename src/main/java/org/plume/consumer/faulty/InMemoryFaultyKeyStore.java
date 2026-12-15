package org.plume.consumer.faulty;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.time.Instant;
import java.util.*;

import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;

/**
 * Default implementation of a faulty key store using a simple {@code ArrayList} to store and retrieve keys.
 */
public class InMemoryFaultyKeyStore implements FaultyKeyStore {

    private final List<FaultyKey> store = new ArrayList<>();


    @Override
    public boolean exists(ConsumerRecord<String, Event> consumerRecord) {
        return store.stream().anyMatch(faultyKey -> equals(faultyKey, consumerRecord));
    }

    @Override
    public Optional<FaultyKey> find(ConsumerRecord<String, Event> consumerRecord) {
        return store.stream()
                .filter(faultyKey -> equals(faultyKey, consumerRecord))
                .findFirst();
    }

    @Override
    public boolean hasExceededMaxReplay(ConsumerRecord<String, Event> consumerRecord, int maxReplayPerMessage) {
        return find(consumerRecord).map(k -> k.replayCount() >= maxReplayPerMessage).orElse(false);
    }

    @Override
    public void append(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel) {
        String hash = new String(consumerRecord.headers().lastHeader(IDEMPOTENCY_KEY).value());

        FaultyKey key = FaultyKey.initial(
            consumerRecord.key(),
            consumerRecord.topic(),
            groupId,
            consumerRecord.value(),
            null,
            hash,
            status,
            statusLabel
        );
        store.add(key);
    }

    @Override
    public void append(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel, String eventString) {
        String hash = new String(consumerRecord.headers().lastHeader(IDEMPOTENCY_KEY).value());

        FaultyKey key = FaultyKey.initial(
            consumerRecord.key(),
            consumerRecord.topic(),
            groupId,
            consumerRecord.value(),
            eventString,
            hash,
            status,
            statusLabel
        );
        store.add(key);
    }

    @Override
    public void upsertStatus(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel) {
        find(consumerRecord)
            .ifPresentOrElse(key -> {
                store.remove(key);
                store.add(copyWithStatus(key, status, statusLabel));
            }, () -> append(consumerRecord, status, groupId, statusLabel));
    }

    private FaultyKey copyWithStatus(FaultyKey key, FaultyKey.Status status, String statusLabel) {
        return new FaultyKey(
            key.uuid(),
            key.key(),
            key.topic(),
            key.groupId(),
            key.event(),
            key.eventString(),
            key.hash(),
            status,
            statusLabel,
            key.createdAt(),
            Instant.now(),
            key.replayCount()
        );
    }

    // Access for testing purposes.
    public List<FaultyKey> getStore() {
        return Collections.unmodifiableList(store);
    }
}
