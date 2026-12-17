package org.plume.consumer.faulty;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.time.Instant;
import java.util.*;

import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;

/**
 * Default implementation of a faulty key store using a simple {@code HashSet} to store and retrieve keys.
 */
public class InMemoryFaultyKeyStore implements FaultyKeyStore {

    private final Set<FaultyKey> store = new HashSet<>();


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
    public boolean hasReachedMaxReplay(ConsumerRecord<String, Event> consumerRecord, int maxReplayPerMessage) {
        return find(consumerRecord).map(k -> k.replayCount() >= maxReplayPerMessage).orElse(false);
    }

    @Override
    public void upsert(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel) {
        find(consumerRecord).ifPresent(store::remove);
        add(consumerRecord, status, groupId, statusLabel);
    }

    @Override
    public void add(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel) {
        add(consumerRecord, status, groupId, statusLabel, null);
    }

    @Override
    public void add(ConsumerRecord<String, Event> consumerRecord, FaultyKey.Status status, String groupId, String statusLabel, String eventString) {
        find(consumerRecord).ifPresentOrElse((_) -> {},
            () -> {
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
            });
    }

    @Override
    public void incrementReplayCount(FaultyKey key) {
        store.remove(key);
        store.add(copy(key, key.status(), key.statusLabel(), key.replayCount() + 1));
    }

    private FaultyKey copy(FaultyKey key, FaultyKey.Status status, String statusLabel, int replayCount) {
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
            replayCount
        );
    }

    // Access for testing purposes.
    public List<FaultyKey> getStore() {
        return store.stream().toList();
    }
}
