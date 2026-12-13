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
import org.plume.consumer.processing.EventIgnoredException;
import org.plume.event.Event;
import org.plume.event.Type;
import org.plume.idempotency.InMemoryIdempotencyKeyStore;
import org.plume.integration.common.AbstractIT;
import org.plume.integration.config.TestProducerProperties;
import org.plume.producer.EventProducer;
import org.plume.producer.ProducerBootstrap;
import org.plume.security.PlainTextSecurity;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.plume.common.Constants.getOrInferDlqTopic;
import static org.plume.common.Constants.getOrInferErrorTopic;
import static org.plume.event.TestEventFactory.buildTestEvent;

public class EventConsumerTest extends AbstractIT {

    static final FlakyHandler flakyHandler = new FlakyHandler();


    @Test
    void should_process_events() throws ExecutionException, InterruptedException {
        List<Event> values = new ArrayList<>();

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
            .build();

        producer.send(new ProducerRecord<>(TOPIC, "key", buildTestEvent())).get();

        eventConsumer.run();

        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                assertThat(values.isEmpty()).isFalse();
                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_handle_duplicates() {
        List<Event> values = new ArrayList<>();

        // Event must be created once to share the same timestamp.
        Event event = buildTestEvent();

        String dlqTopic = getOrInferDlqTopic(null, TOPIC);
        createTopic(dlqTopic, 1, (short) 1);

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
                (_, value) -> values.add(value))
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableIdempotencyCheck()
            .idempotencyKeyStore(new InMemoryIdempotencyKeyStore())
            .dlqTopic(dlqTopic)
            .build();

        // Subscribes to DLQ topic.
        consumer.subscribe(List.of(dlqTopic));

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
                assertThat(values.size()).isEqualTo(1);

                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
                ConsumerRecord<String, Event> record = records.records(dlqTopic).iterator().next();

                assertThat(record).isNotNull();
                assertThat(record.value().payload()).isEqualTo("Duplicate event detected by consumer-side idempotency");
                assertThat(record.value().metadata().type()).isEqualTo(Type.DUPLICATE);
                assertThat(record.value().metadata().name()).isEqualTo("event-consumer-duplicate");

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_send_ignored_events_to_dlq() {
        List<Event> values = new ArrayList<>();

        Event event = buildTestEvent();

        String dlqTopic = getOrInferDlqTopic(null, TOPIC);
        createTopic(dlqTopic, 1, (short) 1);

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
                (_, _) -> { throw new EventIgnoredException("Event ignored"); })
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .enableIdempotencyCheck()
            .idempotencyKeyStore(new InMemoryIdempotencyKeyStore())
            .dlqTopic(dlqTopic)
            .build();

        // Subscribes to DLQ topic.
        consumer.subscribe(List.of(dlqTopic));

        eventProducer.publish(TOPIC, "key", event);
        eventConsumer.run();

        // Asserts duplicate has been consumed and published to DLQ.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                assertThat(values.size()).isEqualTo(0);

                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
                ConsumerRecord<String, Event> record = records.records(dlqTopic).iterator().next();

                assertThat(record).isNotNull();
                assertThat(record.value().payload()).isEqualTo("Event ignored by consumer");
                assertThat(record.value().metadata().type()).isEqualTo(Type.IGNORED);
                assertThat(record.value().metadata().name()).isEqualTo("event-consumer-ignored");

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_handle_deserialization_errors() throws ExecutionException, InterruptedException {

        List<Event> values = new ArrayList<>();
        List<String> callback = new ArrayList<>();

        // Builds a String producer to send a malformed event as String.
        Properties producerProps = TestProducerProperties.getProperties(KAFKA_CONTAINER.getBootstrapServers());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        KafkaProducer<String, String> stringProducer = new KafkaProducer<>(producerProps);

        // Builds a malformed event.
        Event event = buildTestEvent();
        String eventString = event.toString();
        eventString = eventString.substring(1, eventString.length() - 1);

        String errorTopic = getOrInferErrorTopic(null, TOPIC);
        createTopic(errorTopic, 1, (short) 1);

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
            .errorCallback((errorOnFallback) -> callback.add(errorOnFallback.key()))
            .errorTopic(errorTopic)
            .build();

        // Subscribes to error topic.
        consumer.subscribe(List.of(errorTopic));

        // Publishes a malformed event using string producer.
        stringProducer.send(new ProducerRecord<>(TOPIC, "key", eventString)).get();

        eventConsumer.run();

        // Asserts duplicate has been consumed and published to DLQ.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
                ConsumerRecord<String, Event> record = records.records(errorTopic).iterator().next();

                // Asserts an event has been published to error topic.
                assertThat(record).isNotNull();
                assertThat(record.value().metadata().type()).isEqualTo(Type.ERROR);
                assertThat(record.value().metadata().name()).isEqualTo("event-consumer-deserialization-error");

                // Asserts error callback has run.
                assertThat(callback.size()).isEqualTo(1);

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_handle_other_processing_errors() throws ExecutionException, InterruptedException {
        List<Event> values = new ArrayList<>();

        String errorTopic = getOrInferErrorTopic(null, TOPIC);
        createTopic(errorTopic, 1, (short) 1);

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
            .errorTopic(errorTopic)
            .build();

        // Subscribes to error topic.
        consumer.subscribe(List.of(errorTopic));

        producer.send(new ProducerRecord<>(TOPIC, "key", buildTestEvent())).get();

        eventConsumer.run();

        // Asserts duplicate has been consumed and published to DLQ.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                // No event received on initial topic.
                assertThat(values.size()).isEqualTo(0);

                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
                ConsumerRecord<String, Event> record = records.records(errorTopic).iterator().next();

                // Asserts an event has been published to error topic.
                assertThat(record).isNotNull();
                assertThat(record.value().metadata().type()).isEqualTo(Type.ERROR);
                assertThat(record.value().metadata().name()).isEqualTo("event-consumer-processing-error");

                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_retry_processing_and_success() throws ExecutionException, InterruptedException {
        List<Event> values = new ArrayList<>();
        flakyHandler.failTimes(2);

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
            .customProperties(Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"))
            .build();

        producer.send(new ProducerRecord<>(TOPIC, "key", buildTestEvent())).get();

        eventConsumer.run();

        // Asserts that handler retried 2 times then succeeded.
        Awaitility
            .await()
            .atMost(Duration.ofSeconds(15))
            .pollInterval(Duration.ofSeconds(2))
            .untilAsserted(() -> {
                assertThat(values.isEmpty()).isTrue();
                assertThat(flakyHandler.getInvocations()).isEqualTo(3);
                assertThat(flakyHandler.getSuccesses()).isEqualTo(1);
                eventConsumer.stop(); // Closes polling thread.
            });
    }

    @Test
    void should_retry_processing_and_fail_on_max_retries() throws ExecutionException, InterruptedException {
        List<Event> values = new ArrayList<>();
        flakyHandler.failTimes(4);

        String errorTopic = getOrInferErrorTopic(null, TOPIC);
        createTopic(errorTopic, 1, (short) 1);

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
            .errorTopic(errorTopic)
            .build();

        // Subscribes to error topic.
        consumer.subscribe(List.of(errorTopic));

        producer.send(new ProducerRecord<>(TOPIC, "key", buildTestEvent())).get();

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

                // Asserts that event has been published to error topic.
                ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
                ConsumerRecord<String, Event> record = records.records(errorTopic).iterator().next();

                assertThat(record).isNotNull();
                assertThat(record.value().metadata().type()).isEqualTo(Type.ERROR);
                assertThat(record.value().metadata().name()).isEqualTo("event-consumer-max-retries-exceeded");

                eventConsumer.stop(); // Closes polling thread.
            });
    }
}
