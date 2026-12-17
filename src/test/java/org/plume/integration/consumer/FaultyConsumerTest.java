package org.plume.integration.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.plume.consumer.ConsumerBootstrap;
import org.plume.consumer.EventConsumer;
import org.plume.consumer.faulty.FaultyKey;
import org.plume.consumer.faulty.InMemoryFaultyKeyStore;
import org.plume.event.Event;
import org.plume.event.Type;
import org.plume.idempotency.InMemoryIdempotencyKeyStore;
import org.plume.idempotency.hash.Sha256HashGenerator;
import org.plume.integration.common.AbstractIT;
import org.plume.integration.config.TestProducerProperties;
import org.plume.producer.EventProducer;
import org.plume.producer.ProducerBootstrap;
import org.plume.security.PlainTextSecurity;
import org.plume.serialization.EventDeserializationException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.plume.common.Constants.getOrInferDlqTopic;
import static org.plume.event.EventHeaders.IDEMPOTENCY_KEY;
import static org.plume.event.TestEventFactory.buildTestEvent;

public class FaultyConsumerTest extends AbstractIT {

    static final FlakyHandler flakyHandler = new FlakyHandler();


    @Test
    void should_store_deserialization_errors() throws ExecutionException, InterruptedException {

        List<Event> values = new ArrayList<>();

        // Builds a String producer to send a malformed event as String.
        Properties producerProps = TestProducerProperties.getProperties(KAFKA_CONTAINER.getBootstrapServers());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> stringProducer = new KafkaProducer<>(producerProps);

        // Builds a malformed event.
        Event event = buildTestEvent();
        String eventString = event.toString();
        eventString = eventString.substring(1, eventString.length() - 1);

        // Builds required idempotency key header, normally handled by EventProducer.
        String hash = new Sha256HashGenerator().hash(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "key", eventString);
        record.headers().add(IDEMPOTENCY_KEY, hash.getBytes());

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group")
            .forTopic(TOPIC)
            .build();

        EventConsumer eventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Publishes a malformed event using string producer.
        stringProducer.send(record).get();

        eventConsumer.run();

        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                List<FaultyKey> store = faultyKeyStore.getStore();

                // Asserts a faulty key has been stored.
                assertThat(store.size()).isEqualTo(1);

                FaultyKey faultyKey = store.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.DESERIALIZATION_FAIL);
                assertThat(faultyKey.event().metadata().type()).isEqualTo(Type.ERROR);
                assertThat(faultyKey.event().payload()).isInstanceOf(EventDeserializationException.class);
                assertThat(faultyKey.eventString()).isNotNull();

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_store_other_processing_errors() {
        List<Event> values = new ArrayList<>();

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

        // Creates consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group")
            .forTopic(TOPIC)
            .build();

        EventConsumer eventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, _) -> { throw new RuntimeException("Processing error"); })
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        eventProducer.publish(TOPIC, "key", buildTestEvent());
        eventConsumer.run();

        // Asserts duplicate has been consumed and published to DLQ.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                List<FaultyKey> store = faultyKeyStore.getStore();

                // Asserts a faulty key has been stored.
                assertThat(store.size()).isEqualTo(1);

                FaultyKey faultyKey = store.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.PROCESS_FAIL);
                assertThat(faultyKey.eventString()).isNull();

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_retry_processing_and_store_error_on_max_retries() {
        List<Event> values = new ArrayList<>();
        flakyHandler.failTimes(4);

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

        // Default max retries value.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group")
            .forTopic(TOPIC)
            .build();

        EventConsumer eventConsumer = EventConsumer.with(
                consumerBootstrap,
                flakyHandler)
            .maxRetriesPerMessage(4)
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        eventProducer.publish(TOPIC, "key", buildTestEvent());
        eventConsumer.run();

        // Asserts that handler retried 3 times then exceeded max retries.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                assertThat(values.isEmpty()).isTrue();
                assertThat(flakyHandler.getInvocations()).isEqualTo(4);
                assertThat(flakyHandler.getSuccesses()).isZero();

                List<FaultyKey> store = faultyKeyStore.getStore();

                // Asserts a faulty key has been stored.
                assertThat(store.size()).isEqualTo(1);

                FaultyKey faultyKey = store.getFirst();

                assertThat(faultyKey.key()).isEqualTo("key");
                assertThat(faultyKey.topic()).isEqualTo(TOPIC);
                assertThat(faultyKey.groupId()).isEqualTo("test-eventconsumer-group");
                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.REPLAY_REQUESTED);
                assertThat(faultyKey.eventString()).isNull();

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_not_store_key_on_deserialization_error_if_already_exists() throws ExecutionException, InterruptedException {
        List<Event> values = new ArrayList<>();

        // Builds a String producer to send a malformed event as String.
        Properties producerProps = TestProducerProperties.getProperties(KAFKA_CONTAINER.getBootstrapServers());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> stringProducer = new KafkaProducer<>(producerProps);

        // Builds a malformed event.
        Event event = buildTestEvent();
        String eventString = event.toString();
        eventString = eventString.substring(1, eventString.length() - 1);

        // Builds required idempotency key header, normally handled by EventProducer.
        String hash = new Sha256HashGenerator().hash(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "key", eventString);
        record.headers().add(IDEMPOTENCY_KEY, hash.getBytes());

        // Creates store.
        InMemoryFaultyKeyStore faultyKeyStore = new InMemoryFaultyKeyStore();

        // Creates consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group")
            .forTopic(TOPIC)
            .build();

        EventConsumer eventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Publishes a malformed event twice using string producer.
        stringProducer.send(record).get();
        stringProducer.send(record).get();

        eventConsumer.run();

        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                List<FaultyKey> store = faultyKeyStore.getStore();

                // Asserts a faulty key has been stored only once.
                assertThat(store.size()).isEqualTo(1);

                FaultyKey faultyKey = store.getFirst();

                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.DESERIALIZATION_FAIL);
                assertThat(faultyKey.eventString()).isNotNull();

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_not_store_key_on_processing_error_if_already_exists() {
        List<Event> values = new ArrayList<>();

        // Event must be created once to share the same timestamp.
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

        // Creates consumer.
        ConsumerBootstrap consumerBootstrap = ConsumerBootstrap.with(
                KAFKA_CONTAINER.getBootstrapServers(),
                "client-consumer",
                new PlainTextSecurity(),
                "test-eventconsumer-group")
            .forTopic(TOPIC)
            .build();

        EventConsumer eventConsumer = EventConsumer.with(
                consumerBootstrap,
                (_, _) -> { throw new RuntimeException("Processing error"); })
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableFaultyHandling()
            .faultyKeyStore(faultyKeyStore)
            .build();

        // Publishes same event twice.
        eventProducer.publish(TOPIC, "key", event);
        eventProducer.publish(TOPIC, "key", event);

        eventConsumer.run();

        // Asserts duplicate has been consumed and published to DLQ.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                List<FaultyKey> store = faultyKeyStore.getStore();

                // Asserts a faulty key has been stored only once.
                assertThat(store.size()).isEqualTo(1);

                FaultyKey faultyKey = store.getFirst();

                assertThat(faultyKey.status()).isEqualTo(FaultyKey.Status.PROCESS_FAIL);
                assertThat(faultyKey.eventString()).isNull();

                eventConsumer.stop(); // Closes polling thread.
            });
    }
}
