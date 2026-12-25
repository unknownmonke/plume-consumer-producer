package org.plume.integration.consumer;

import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.plume.consumer.ConsumerBootstrap;
import org.plume.consumer.EventConsumer;
import org.plume.consumer.faulty.FaultyKey;
import org.plume.consumer.faulty.InMemoryFaultyKeyStore;
import org.plume.consumer.retry.RetriableException;
import org.plume.event.Event;
import org.plume.event.EventFactory;
import org.plume.event.Identity;
import org.plume.event.Source;
import org.plume.integration.common.AbstractIT;
import org.plume.producer.EventProducer;
import org.plume.producer.ProducerBootstrap;
import org.plume.security.PlainTextSecurity;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.plume.consumer.faulty.FaultyKey.Status.*;
import static org.plume.event.TestEventFactory.buildTestEvent;

public class ReplayConsumerTest extends AbstractIT {

    static final FlakyHandler flakyHandler = new FlakyHandler();


    @Test
    void should_replay_events() {
        List<Event> values = new ArrayList<>();
        flakyHandler.failTimes(3);

        Event event = buildTestEvent();

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates producer.
        ProducerBootstrap producerBootstrap = ProducerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-producer",
                new PlainTextSecurity())
            .build();

        // Uses an EventProducer to produce with correct headers (idempotency key...).
        EventProducer eventProducer = EventProducer.with(producerBootstrap).build();

        // Creates a first consumer that will trigger a replay.
        ConsumerBootstrap faultyConsumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-faulty")
            .forTopic(TOPIC)
            .build();

        EventConsumer faultyEventConsumer = EventConsumer.with(
                faultyConsumerBootstrap,
                flakyHandler)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Creates a replay consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-replay")
            .forTopic(TOPIC)
            .build();

        EventConsumer replayEventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .enableReplayHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        eventProducer.publish(TOPIC, "key", event);

        faultyEventConsumer.run();

        // Asserts event has been stored to be replayed.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(20))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                List<FaultyKey> storeSnapshot = faultyKeyStore.getStore();

                assertThat(storeSnapshot.size()).isEqualTo(1);

                FaultyKey faultyKey = storeSnapshot.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.REPLAY_REQUESTED);

                faultyEventConsumer.stop(); // Closes polling thread.

                // Launches replay consumer
                replayEventConsumer.run();

                // Asserts store has been updated with REPLAY_OK status, and event has been processed successfully.
                Awaitility
                    .await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(values.size()).isEqualTo(1);

                        Event received = values.getFirst();
                        assertThat(received).isEqualTo(event);

                        List<FaultyKey> updatedStoreSnapshot = faultyKeyStore.getStore();

                        assertThat(updatedStoreSnapshot.size()).isEqualTo(1);

                        FaultyKey newFaultyKey = updatedStoreSnapshot.getFirst();

                        assertThat(newFaultyKey.groupId()).isEqualTo("test-eventconsumer-group-replay");
                        assertThat(newFaultyKey.status()).isEqualTo(FaultyKey.Status.REPLAY_OK);
                });

                replayEventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_ko_when_max_replay_reached() {
        List<Event> values = new ArrayList<>();

        Event event = buildTestEvent();

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates producer.
        ProducerBootstrap producerBootstrap = ProducerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-producer",
                new PlainTextSecurity())
            .build();

        // Uses an EventProducer to produce with correct headers (idempotency key...).
        EventProducer eventProducer = EventProducer.with(producerBootstrap).build();

        // Creates a first consumer that will trigger a replay.
        ConsumerBootstrap faultyConsumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-faulty")
            .forTopic(TOPIC)
            .build();

        EventConsumer faultyEventConsumer = EventConsumer.with(
                faultyConsumerBootstrap,
                flakyHandler)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Creates a replay consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-replay")
            .forTopic(TOPIC)
            .build();

        EventConsumer replayEventConsumer = EventConsumer.with(
                consumerBootstrap,
                flakyHandler)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .enableReplayHandling()
            .maxReplaysPerMessage(0)
            .faultyKeyStore(faultyKeyStore)
            .build();

        eventProducer.publish(TOPIC, "key", event);

        flakyHandler.failTimes(3);
        faultyEventConsumer.run();

        // Asserts event has been stored to be replayed.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(20))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                List<FaultyKey> storeSnapshot = faultyKeyStore.getStore();

                assertThat(storeSnapshot.size()).isEqualTo(1);

                FaultyKey faultyKey = storeSnapshot.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.REPLAY_REQUESTED);

                faultyEventConsumer.stop(); // Closes polling thread.

                // Launches replay consumer
                flakyHandler.failTimes(3);
                replayEventConsumer.run();

                // Asserts store has been updated with REPLAY_KO status after max replays reached.
                Awaitility
                    .await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(values.size()).isEqualTo(0);

                        List<FaultyKey> updatedStoreSnapshot = faultyKeyStore.getStore();

                        assertThat(updatedStoreSnapshot.size()).isEqualTo(1);

                        FaultyKey newFaultyKey = updatedStoreSnapshot.getFirst();

                        assertThat(newFaultyKey.groupId()).isEqualTo("test-eventconsumer-group-replay");
                        assertThat(newFaultyKey.status()).isEqualTo(FaultyKey.Status.REPLAY_KO);
                        assertThat(newFaultyKey.replayCount()).isEqualTo(0);
                    });

                replayEventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_not_reprocess_failed_keys() {
        List<Event> values = new ArrayList<>();

        Event event = buildTestEvent();

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates producer.
        ProducerBootstrap producerBootstrap = ProducerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-producer",
                new PlainTextSecurity())
            .build();

        // Uses an EventProducer to produce with correct headers (idempotency key...).
        EventProducer eventProducer = EventProducer.with(producerBootstrap).build();

        // Creates a first consumer that will trigger a failure.
        ConsumerBootstrap faultyConsumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-faulty")
            .forTopic(TOPIC)
            .build();

        EventConsumer faultyEventConsumer = EventConsumer.with(
                faultyConsumerBootstrap,
                (_, _) -> { throw new RuntimeException("Processing error"); })
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Creates a replay consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-replay")
            .forTopic(TOPIC)
            .build();

        EventConsumer replayEventConsumer = EventConsumer.with(
                consumerBootstrap,
                flakyHandler)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .enableReplayHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        eventProducer.publish(TOPIC, "key", event);

        faultyEventConsumer.run();

        // Asserts event has been stored to be replayed.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(20))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                List<FaultyKey> storeSnapshot = faultyKeyStore.getStore();

                assertThat(storeSnapshot.size()).isEqualTo(1);

                FaultyKey faultyKey = storeSnapshot.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.PROCESS_FAIL);

                faultyEventConsumer.stop(); // Closes polling thread.

                // Launches replay consumer
                replayEventConsumer.run();

                // Asserts store has not been updated and event has not been reprocessed.
                Awaitility
                    .await()
                    .atMost(Duration.ofSeconds(10))
                    .pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(values.size()).isEqualTo(0);

                        List<FaultyKey> updatedStoreSnapshot = faultyKeyStore.getStore();

                        assertThat(updatedStoreSnapshot.size()).isEqualTo(1);

                        FaultyKey newFaultyKey = updatedStoreSnapshot.getFirst();

                        assertThat(newFaultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                        assertThat(newFaultyKey.status()).isEqualTo(FaultyKey.Status.PROCESS_FAIL);
                        assertThat(newFaultyKey.replayCount()).isEqualTo(0);
                    });

                replayEventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_not_process_event_if_others_are_in_replay_for_key() {
        List<Event> values = new ArrayList<>();
        flakyHandler.failTimes(3);

        Event event = buildTestEvent();
        Event otherEvent = EventFactory.buildInitial(
            "other payload",
            new Source("plume-test", "plume"),
            new Identity("test"),
            Instant.now(),
            "test-event-2",
            null);

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates producer.
        ProducerBootstrap producerBootstrap = ProducerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-producer",
                new PlainTextSecurity())
            .build();

        // Uses an EventProducer to produce with correct headers (idempotency key...).
        EventProducer eventProducer = EventProducer.with(producerBootstrap).build();

        // Creates a first consumer that will trigger a replay.
        ConsumerBootstrap faultyConsumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-faulty")
            .forTopic(TOPIC)
            .build();

        EventConsumer faultyEventConsumer = EventConsumer.with(
                faultyConsumerBootstrap,
                flakyHandler)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Creates a replay consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-replay")
            .forTopic(TOPIC)
            .build();

        EventConsumer replayEventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .enableReplayHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Publishes first event that will be stored for replay.
        eventProducer.publish(TOPIC, "key", event);

        faultyEventConsumer.run();

        // Asserts first event has been stored to be replayed.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(20))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                List<FaultyKey> storeSnapshot = faultyKeyStore.getStore();

                assertThat(storeSnapshot.size()).isEqualTo(1);

                FaultyKey faultyKey = storeSnapshot.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                assertThat(faultyKey.status()).isEqualTo(REPLAY_REQUESTED);
                assertThat(faultyKey.statusLabel())
                    .isEqualTo("Max retries exceeded (3) for key: key");

                faultyEventConsumer.stop(); // Closes polling thread.

                // Clears topic.
                adminClient.deleteRecords(
                    Map.of(new TopicPartition(TOPIC, 0), RecordsToDelete.beforeOffset(-1))).all().get();

                // Publishes other event.
                eventProducer.publish(TOPIC, "key", otherEvent);

                // Launches replay consumer
                replayEventConsumer.run();

                // Asserts second event has not been processed.
                Awaitility
                    .await()
                    .atMost(Duration.ofSeconds(20))
                    .pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(values.size()).isEqualTo(0);

                        List<FaultyKey> updatedStoreSnapshot = faultyKeyStore.getStore();

                        assertThat(updatedStoreSnapshot.size()).isEqualTo(2);

                        FaultyKey newFaultyKey = updatedStoreSnapshot.getLast();

                        assertThat(newFaultyKey.key()).isEqualTo("key");
                        assertThat(newFaultyKey.topic()).isEqualTo(TOPIC);
                        assertThat(newFaultyKey.groupId()).isEqualTo("test-eventconsumer-group-replay");
                        assertThat(newFaultyKey.status()).isEqualTo(REPLAY_REQUESTED);
                        assertThat(newFaultyKey.statusLabel())
                            .isEqualTo("Earlier events to replay exist for key: {key}. Event will enter replay loop to preserve ordering.");

                        replayEventConsumer.stop(); // Closes polling thread.
                    });
            });
    }

    @Test
    void should_not_replay_event_if_not_oldest_for_key() {
        List<Event> values = new ArrayList<>();

        Event event = buildTestEvent();
        Event otherEvent = EventFactory.buildInitial(
            "other payload",
            new Source("plume-test", "plume"),
            new Identity("test"),
            Instant.now(),
            "test-event-2",
            null);

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates producer.
        ProducerBootstrap producerBootstrap = ProducerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-producer",
                new PlainTextSecurity())
            .build();

        // Uses an EventProducer to produce with correct headers (idempotency key...).
        EventProducer eventProducer = EventProducer.with(producerBootstrap).build();

        // Creates a first consumer that will trigger a replay.
        ConsumerBootstrap faultyConsumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-faulty")
            .forTopic(TOPIC)
            .build();

        EventConsumer faultyEventConsumer = EventConsumer.with(
                faultyConsumerBootstrap,
                (_, _) -> { throw new RetriableException("Simulated retry"); })
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Creates a replay consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group-replay")
            .forTopic(TOPIC)
            .build();

        EventConsumer replayEventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .enableReplayHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Publishes 2 events that will be stored for replay.
        eventProducer.publish(TOPIC, "key", event);
        eventProducer.publish(TOPIC, "key", otherEvent);

        faultyEventConsumer.run();

        // Asserts first event has been stored to be replayed.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(20))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                List<FaultyKey> storeSnapshot = faultyKeyStore.getStore();

                assertThat(storeSnapshot.size()).isEqualTo(2);

                FaultyKey first = storeSnapshot.getFirst();
                FaultyKey last = storeSnapshot.getLast();

                assertThat(first.status()).isEqualTo(REPLAY_REQUESTED);
                assertThat(last.status()).isEqualTo(REPLAY_REQUESTED);

                faultyEventConsumer.stop(); // Closes polling thread.

                // Clears topic.
                adminClient.deleteRecords(
                    Map.of(new TopicPartition(TOPIC, 0), RecordsToDelete.beforeOffset(-1))).all().get();

                // Publishes the second event again on the replay consumer that should process it.
                eventProducer.publish(TOPIC, "key", otherEvent);

                // Launches replay consumer
                replayEventConsumer.run();

                // Asserts second event has not been replayed because an older event exists for the same key.
                Awaitility
                    .await()
                    .atMost(Duration.ofSeconds(20))
                    .pollInterval(Duration.ofSeconds(2))
                    .untilAsserted(() -> {
                        assertThat(values.size()).isEqualTo(0);

                        List<FaultyKey> updatedStoreSnapshot = faultyKeyStore.getStore();

                        assertThat(updatedStoreSnapshot.size()).isEqualTo(2);

                        FaultyKey faultyKey = storeSnapshot.getLast();

                        assertThat(faultyKey.key()).isEqualTo("key");
                        assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                        assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group-faulty");
                        assertThat(faultyKey.status()).isEqualTo(REPLAY_REQUESTED);

                        replayEventConsumer.stop(); // Closes polling thread.
                    });
            });
    }
}
