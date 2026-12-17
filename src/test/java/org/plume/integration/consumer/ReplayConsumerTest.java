package org.plume.integration.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.plume.consumer.ConsumerBootstrap;
import org.plume.consumer.EventConsumer;
import org.plume.consumer.faulty.FaultyKey;
import org.plume.consumer.faulty.InMemoryFaultyKeyStore;
import org.plume.event.Event;
import org.plume.integration.common.AbstractIT;
import org.plume.producer.EventProducer;
import org.plume.producer.ProducerBootstrap;
import org.plume.security.PlainTextSecurity;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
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
}
