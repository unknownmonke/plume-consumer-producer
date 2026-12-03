package org.plume.consumer.faulty;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.time.Instant;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;

/**
 * Default implementation of a faulty key store using an {@code HashSet} to store and retrieve keys.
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
    public boolean hasExceededMaxReplay(ConsumerRecord<String, Event> consumerRecord, int maxReplayPerMessage) {
        return find(consumerRecord).map(k -> k.replayCount() >= maxReplayPerMessage).orElse(false);
    }

    @Override
    public void create(ConsumerRecord<String, Event> consumerRecord, String groupId, FaultyKey.Status status, String statusLabel) {
        String hash = new String(consumerRecord.headers().lastHeader(IDEMPOTENCY_KEY).value());

        FaultyKey key = FaultyKey.initial(
            consumerRecord.key(),
            consumerRecord.topic(),
            groupId,
            consumerRecord.value(),
            hash,
            status,
            statusLabel
        );
        store.add(key);
    }

    @Override
    public void upsertStatus(ConsumerRecord<String, Event> consumerRecord, String groupId, FaultyKey.Status status, String statusLabel) {
        find(consumerRecord)
            .ifPresentOrElse(key -> {
                store.remove(key);
                store.add(copyWithStatus(key, status, statusLabel));
            }, () -> create(consumerRecord, groupId, status, statusLabel));
    }

    private FaultyKey copyWithStatus(FaultyKey key, FaultyKey.Status status, String statusLabel) {
        return new FaultyKey(
            key.uuid(),
            key.key(),
            key.topic(),
            key.groupId(),
            key.event(),
            key.hash(),
            status,
            statusLabel,
            key.createdAt(),
            Instant.now(),
            key.replayCount()
        );
    }
}
