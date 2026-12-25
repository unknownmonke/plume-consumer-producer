package org.plume.consumer;

import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Headers;
import org.plume.consumer.faulty.FaultyKey;
import org.plume.consumer.faulty.FaultyKeyStore;
import org.plume.consumer.processing.ErrorOnFallback;
import org.plume.consumer.processing.EventIgnoredException;
import org.plume.consumer.retry.MaxRetriesExceededException;
import org.plume.consumer.retry.RetriableException;
import org.plume.consumer.retry.RetryCounter;
import org.plume.event.Event;
import org.plume.event.EventFactory;
import org.plume.event.Type;
import org.plume.idempotency.IdempotencyKeyStore;
import org.plume.lifecycle.ShutdownManager;
import org.plume.lifecycle.StartupManager;
import org.plume.producer.InternalEventProducer;
import org.plume.producer.ProducerBootstrap;
import org.plume.serialization.EventDeserializationException;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static org.plume.common.Constants.*;
import static org.plume.consumer.faulty.FaultyKey.Status.*;

@Slf4j
public class EventConsumer implements Runnable {

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final ConsumerBootstrap consumerBootstrap;
    private final BiConsumer<Headers, Event> consumerFunction;
    private final Consumer<ErrorOnFallback> errorCallback;
    private final StartupManager startupManager;
    private final ShutdownManager shutdownManager;
    private final Map<?, ?> customProperties;
    private final boolean enableIdempotencyCheck;
    private final boolean enableFaultyHandling;
    private final boolean enableReplayHandling;
    private final IdempotencyKeyStore idempotencyKeyStore;
    private final FaultyKeyStore faultyKeyStore;
    private final String dlqTopic;
    private final String errorTopic;
    private final Integer maxRetriesPerMessage;
    private final Integer maxReplaysPerMessage;

    private KafkaConsumer<String, Event> kafkaConsumer;
    private InternalEventProducer internalProducer;
    private RetryCounter retryCounter;


    private EventConsumer(@NonNull ConsumerBootstrap consumerBootstrap,
                          @NonNull BiConsumer<Headers, Event> consumerFunction,
                          Consumer<ErrorOnFallback> errorCallback,
                          StartupManager startupManager,
                          ShutdownManager shutdownManager,
                          Map<?, ?> customProperties,
                          boolean enableIdempotencyCheck,
                          boolean enableFaultyHandling,
                          boolean enableReplayHandling,
                          IdempotencyKeyStore idempotencyKeyStore,
                          FaultyKeyStore faultyKeyStore,
                          String dlqTopic, String errorTopic,
                          Integer maxRetriesPerMessage,
                          Integer maxReplaysPerMessage
    ) {
        log.info("Initializing consumer...");

        this.consumerBootstrap = consumerBootstrap;
        this.consumerFunction = consumerFunction;
        this.errorCallback = errorCallback;
        this.startupManager = startupManager;
        this.shutdownManager = shutdownManager;
        this.customProperties = customProperties;
        this.enableIdempotencyCheck = enableIdempotencyCheck;
        this.enableFaultyHandling = enableFaultyHandling;
        this.enableReplayHandling = maybeEnableReplayHandling(enableReplayHandling, idempotencyKeyStore, faultyKeyStore);
        this.idempotencyKeyStore = maybeSetIdempotencyStore(idempotencyKeyStore);
        this.faultyKeyStore = maybeSetFaultyStore(faultyKeyStore);
        this.dlqTopic = dlqTopic;
        this.errorTopic = errorTopic;
        this.maxRetriesPerMessage = setOrDefault(maxRetriesPerMessage, MAX_RETRIES);
        this.maxReplaysPerMessage = setOrDefault(maxReplaysPerMessage, MAX_REPLAYS);

        setupConsumer();
    }


    public static ConsumerBuilder with(ConsumerBootstrap consumerBootstrap,
                                       BiConsumer<Headers, Event> consumerFunction) {
        return new ConsumerBuilder(consumerBootstrap, consumerFunction);
    }

    private void setupConsumer() {
        this.kafkaConsumer = new KafkaConsumer<>(buildConfig());
        this.internalProducer = buildInternalProducer();
        addStartupHook();
        addShutdownHook();

        this.retryCounter = new RetryCounter(maxRetriesPerMessage);
    }

    private Properties buildConfig() {
        Properties config = new Properties();

        // Applies common configuration.
        config.putAll(consumerBootstrap.properties());

        // Registers supplied custom properties.
        if (customProperties != null) {
            config.putAll(customProperties);
        }
        return config;
    }

    // Internal events use the same schema when validation is enabled.
    private InternalEventProducer buildInternalProducer() {
        ProducerBootstrap internalProducerBootstrap = ProducerBootstrap.with(
                consumerBootstrap.getBootstrapServers(),
                consumerBootstrap.getClientId() + "-internal-producer",
                consumerBootstrap.getSecurity())
            .withSchemaValidation(consumerBootstrap.getSchemaRegistryConfig())
            .build();

        return new InternalEventProducer(internalProducerBootstrap);
    }

    /**
     * Adds delaying startup hook if any.
     */
    private void addStartupHook() {
        if (startupManager != null) {
            startupManager.registerStartupHook(this);
        }
    }

    /**
     * Adds provided hook or registers a default one that will stop the consumer.
     */
    private void addShutdownHook() {
        if (shutdownManager == null) {
            // Registers default shutdown hook.
            Runtime.getRuntime().addShutdownHook(new Thread(this::stop));

        } else {
            // Registers provided hook.
            shutdownManager.registerShutdownHook(this);
        }
    }

    private IdempotencyKeyStore maybeSetIdempotencyStore(IdempotencyKeyStore idempotencyKeyStore) {
        if (!enableIdempotencyCheck) {
            log.warn("Consumer-side idempotency feature is explicitly disabled. "
                + "Duplicate events will not be detected and may be processed more than once.");

        } else if (idempotencyKeyStore == null) {
            throw new IllegalStateException(
                "Idempotency check is active without an IdempotencyKeyStore implementation. " +
                    "Provide one via idempotencyKeyStore(...) " +
                    "or remove enableIdempotencyCheck() for default+ behavior.");
        }
        return idempotencyKeyStore;
    }

    private FaultyKeyStore maybeSetFaultyStore(FaultyKeyStore faultyKeyStore) {
        if (!enableFaultyHandling) {
            log.warn("Faulty handling feature is explicitly disabled. "
                + "Events in error will be redirected to an error topic and cannot be replayed by this consumer.");

        } else if (faultyKeyStore == null) {
            throw new IllegalStateException(
                "Faulty handling is active without a FaultyKeyStore implementation. " +
                    "Provide one via faultyKeyStore(...) " +
                    "or remove enableFaultyHandling() for default behavior.");
        }
        return faultyKeyStore;
    }

    private boolean maybeEnableReplayHandling(boolean enableReplayHandling,
                                              IdempotencyKeyStore idempotencyKeyStore, FaultyKeyStore faultyKeyStore) {
        if (enableReplayHandling && faultyKeyStore == null) {
            throw new IllegalStateException(
                "Replay handling requires a FaultyKeyStore implementation. " +
                    "Provide one via faultyKeyStore(...) " +
                    "or remove enableReplayHandling() for default behavior.");
        }
        if (enableReplayHandling && idempotencyKeyStore == null) {
            log.warn("Replay handling is enabled without an IdempotencyKeyStore implementation. "
                + "Duplicate events will not be detected and may be replayed more than once.");
        }
        return enableReplayHandling;
    }

    /* ------------------------------------------------------------------------ */

    /**
     * Polls into a separate thread to not block main thread on infinite loop.
     */
    @Override
    public void run() {
        new Thread(() -> {
            try {
                kafkaConsumer.subscribe(consumerBootstrap.getTopics());
                log.info("Subscribed to topics: {}", kafkaConsumer.listTopics().keySet());

                while (!closed.get()) {
                    ConsumerRecords<String, Event> records = kafkaConsumer.poll(Duration.ofSeconds(5));

                    for (ConsumerRecord<String, Event> record : records) {
                        log.info("-------- Processing record: key={}, topic={} at offset={} --------", record.key(), record.topic(), record.offset());
                        maybeProcessRecord(record);
                    }
                }
            } catch (WakeupException e) {
                // Ignores exception if closing.
                if (!closed.get()) throw e;

            } catch (Exception e) {
                log.error("Error in consumer thread: ", e);

            } finally {
                kafkaConsumer.close();
                log.info("Consumer stopped.");
            }
        }).start();
    }

    public void stop() {
        closed.set(true);
        kafkaConsumer.wakeup();
    }

    private void maybeProcessRecord(ConsumerRecord<String, Event> consumerRecord) {

        if (consumerRecord.value().payload() instanceof EventDeserializationException) {
            handleDeserializationError(consumerRecord);
            return;
        }
        if (enableIdempotencyCheck) {
            if (isDuplicate(consumerRecord)) {
                publishDlqEvent(consumerRecord, Type.DUPLICATE);
                return;
            }
        }
        if (enableReplayHandling) {
            Optional<FaultyKey> key$ = faultyKeyStore.find(consumerRecord);

            if (key$.isPresent()) {
                FaultyKey key = key$.get();

                switch (key.status()) {
                    case REPLAY_REQUESTED -> {
                        if (faultyKeyStore.hasReachedMaxReplay(key, maxReplaysPerMessage)) {

                            String message = String.format(
                                "Max replays exceeded (%s) for key: %s", maxReplaysPerMessage, consumerRecord.key());

                            log.info(message);
                            faultyKeyStore.upsert(consumerRecord, REPLAY_KO, consumerBootstrap.getGroupId(), message);
                            return;

                        } else if (faultyKeyStore.isOldestReplayEvent(key)) {
                            faultyKeyStore.incrementReplayCount(key);

                        } else {
                            return;
                        }
                    }
                    case REPLAY_OK -> {}
                    default -> {
                        return;
                    }
                }
            } else if (faultyKeyStore.existsForKey(consumerRecord)) {

                String message = String.format(
                    "Earlier events to replay exist for key: {%s}. Event will enter replay loop to preserve ordering.",
                    consumerRecord.key());

                log.info(message);
                faultyKeyStore.upsert(consumerRecord, REPLAY_REQUESTED, consumerBootstrap.getGroupId(), message);
                return;
            }
        }
        processRecordWithRetries(consumerRecord);
    }

    private void processRecordWithRetries(ConsumerRecord<String, Event> consumerRecord) {
        try {
            while(true) { // This loop should never throw.
                try {
                    consumerFunction
                        .andThen(onSuccess(consumerRecord))
                        .accept(consumerRecord.headers(), consumerRecord.value());
                    break;

                } catch (RetriableException re) {
                    log.warn("RetriableException occurred while processing record: {}", re.getMessage());

                    retryCounter.increment(consumerRecord);

                    if (!retryCounter.canRetry(consumerRecord)) {
                        handleMaxRetriesExceeded(consumerRecord);
                        break;
                    }
                } catch (EventIgnoredException e) {
                    log.debug("Ignored event for key {{}}: {}", consumerRecord.key(), e.getMessage());
                    publishDlqEvent(consumerRecord, Type.IGNORED);
                    break;

                } catch (Exception e) {
                    log.error("Unrecoverable error while processing record for key {{}}: {}", consumerRecord.key(), e.getMessage(), e);
                    handleProcessingError(consumerRecord, e);
                    break;
                }
            }
        } finally {
            // Resets counter on success or if max retries are exceeded.
            retryCounter.remove(consumerRecord);
        }
    }

    private BiConsumer<Headers, Event> onSuccess(ConsumerRecord<String, Event> consumerRecord) {
        return (_, _) -> {
            if (enableReplayHandling && faultyKeyStore.exists(consumerRecord)) {
                faultyKeyStore.upsert(consumerRecord, REPLAY_OK, consumerBootstrap.getGroupId(), "");
            }
            if (enableIdempotencyCheck) {
                idempotencyKeyStore.save(consumerRecord, consumerBootstrap.getGroupId());
            }
        };
    }

    /* ------------------------------------------------------------------------ */

    private boolean isDuplicate(ConsumerRecord<String, Event> consumerRecord) {
        if (idempotencyKeyStore.exists(consumerRecord, consumerBootstrap.getGroupId())) {

            log.info("⚠ Duplicate event detected: key={}, topic={} at offset={}",
                consumerRecord.key(), consumerRecord.topic(), consumerRecord.offset());
            return true;
        }
        return false;
    }

    /**
     * Publishes duplicate or ignored events to DLQ.
     */
    private void publishDlqEvent(ConsumerRecord<String, Event> originalRecord, Type type) {
        String destination = getOrInferDlqTopic(dlqTopic, originalRecord.topic());
        String key = originalRecord.key();
        Event event = originalRecord.value();

        String name, reason;

        reason = switch (type) {
            case DUPLICATE -> {
                name = "event-consumer-duplicate";
                yield "Duplicate event detected by consumer-side idempotency";
            }
            case IGNORED -> {
                name = "event-consumer-ignored";
                yield "Event ignored by consumer";
            }
            default -> throw new IllegalArgumentException("Unsupported type: " + type);
        };

        Event dlqEvent = EventFactory.buildFollowup(reason, type, name, event);

        log.info("(Publishing {} event to DLQ: key={}, topic={})", type.name(), key, destination);
        internalProducer.publish(destination, key, dlqEvent);
    }

    /* ------------------------------------------------------------------------ */

    private void handleDeserializationError(ConsumerRecord<String, Event> consumerRecord) {
        if (enableFaultyHandling) {
            EventDeserializationException deserializationException = (EventDeserializationException) consumerRecord.value().payload();
            String message = deserializationException.getMessage();
            String eventString = deserializationException.getOriginEvent();

            // Does not add if already present.
            faultyKeyStore.add(consumerRecord, DESERIALIZATION_FAIL, consumerBootstrap.getGroupId(), message, eventString);

        } else {
            publishErrorEvent(consumerRecord);
            maybeApplyErrorCallback(consumerRecord);
        }
    }

    private void handleMaxRetriesExceeded(ConsumerRecord<String, Event> consumerRecord) {
        if (enableFaultyHandling || enableReplayHandling) {
            String message = String.format(
                "Max retries exceeded (%s) for key: %s", maxRetriesPerMessage, consumerRecord.key());
            log.info(message);

            // Upserts with updated status if already present (only possibility : REPLAY_REQUESTED, REPLAY_OK when duplicate and idempotency disabled).
            faultyKeyStore.upsert(consumerRecord, REPLAY_REQUESTED, consumerBootstrap.getGroupId(), message);

        } else {
            publishErrorEvent(
                new MaxRetriesExceededException(
                    String.format("Max retries exceeded (%s) for key: %s", maxRetriesPerMessage, consumerRecord.key())),
                "event-consumer-max-retries-exceeded",
                consumerRecord);
        }
    }

    private void handleProcessingError(ConsumerRecord<String, Event> consumerRecord, Exception e) {
        if (enableFaultyHandling || enableReplayHandling) {
            String message = String.format(
                "Processing error for key: {%s} - %s", consumerRecord.key(), e.getMessage());
            log.info(message);

            // Upserts with updated status if already present.
            faultyKeyStore.upsert(consumerRecord, PROCESS_FAIL, consumerBootstrap.getGroupId(), message);

        } else {
            publishErrorEvent(e, "event-consumer-processing-error", consumerRecord);
        }
    }

    private void publishErrorEvent(Object payload, String name, ConsumerRecord<String, Event> consumerRecord) {
        Event errorEvent = EventFactory.buildFollowup(payload, Type.ERROR, name, consumerRecord.value());
        publishErrorEvent(consumerRecord.key(), errorEvent, consumerRecord.topic());
    }

    private void publishErrorEvent(ConsumerRecord<String, Event> consumerRecord) {
        publishErrorEvent(consumerRecord.key(), consumerRecord.value(), consumerRecord.topic());
    }

    private void publishErrorEvent(String key, Event event, String topic) {
        String destination = getOrInferErrorTopic(errorTopic, topic);

        log.info("(Publishing ERROR event to error topic: key={}, topic={})", key, destination);
        internalProducer.publish(destination, key, event);
    }

    /**
     * Applies user-provided callback if present.
     */
    private void maybeApplyErrorCallback(ConsumerRecord<String, Event> consumerRecord) {
        if (this.errorCallback != null) {
            Event errorEvent = consumerRecord.value();
            EventDeserializationException exception = (EventDeserializationException) errorEvent.payload();

            this.errorCallback.accept(
                new ErrorOnFallback(errorEvent, consumerRecord.key(), consumerRecord.offset(), consumerRecord.partition(), exception));
        }
    }

    /* ------------------------------------------------------------------------ */

    /**
     * Restricted builder for optional arguments only.
     */
    @RequiredArgsConstructor
    public static class ConsumerBuilder {

        private final ConsumerBootstrap consumerBootstrap;
        private final BiConsumer<Headers, Event> consumerFunction;

        private Consumer<ErrorOnFallback> errorCallback;
        private StartupManager startupManager;
        private ShutdownManager shutdownManager;
        private Map<?, ?> customProperties;
        private boolean enableIdempotencyCheck = false;
        private boolean enableFaultyHandling = false;
        private boolean enableReplayHandling = false;
        private IdempotencyKeyStore idempotencyKeyStore;
        private FaultyKeyStore faultyKeyStore;
        private String dlqTopic;
        private String errorTopic;
        private Integer maxRetriesPerMessage;
        private Integer maxReplaysPerMessage;


        public ConsumerBuilder errorCallback(Consumer<ErrorOnFallback> errorCallback) {
            this.errorCallback = errorCallback;
            return this;
        }

        public ConsumerBuilder startupManager(StartupManager startupManager) {
            this.startupManager = startupManager;
            return this;
        }

        public ConsumerBuilder shutdownManager(ShutdownManager shutdownManager) {
            this.shutdownManager = shutdownManager;
            return this;
        }

        public ConsumerBuilder customProperties(Map<?, ?> customProperties) {
            this.customProperties = customProperties;
            return this;
        }

        public ConsumerBuilder enableIdempotencyCheck() {
            this.enableIdempotencyCheck = true;
            return this;
        }

        public ConsumerBuilder enableFaultyHandling() {
            this.enableFaultyHandling = true;
            return this;
        }

        public ConsumerBuilder enableReplayHandling() {
            this.enableReplayHandling = true;
            return this;
        }

        public ConsumerBuilder idempotencyKeyStore(IdempotencyKeyStore idempotencyKeyStore) {
            this.idempotencyKeyStore = idempotencyKeyStore;
            return this;
        }

        public ConsumerBuilder faultyKeyStore(FaultyKeyStore faultyKeyStore) {
            this.faultyKeyStore = faultyKeyStore;
            return this;
        }

        public ConsumerBuilder dlqTopic(String dlqTopic) {
            this.dlqTopic = dlqTopic;
            return this;
        }

        public ConsumerBuilder errorTopic(String errorTopic) {
            this.errorTopic = errorTopic;
            return this;
        }

        public ConsumerBuilder maxRetriesPerMessage(Integer maxRetriesPerMessage) {
            this.maxRetriesPerMessage = maxRetriesPerMessage;
            return this;
        }

        public ConsumerBuilder maxReplaysPerMessage(Integer maxReplaysPerMessage) {
            this.maxReplaysPerMessage = maxReplaysPerMessage;
            return this;
        }

        public EventConsumer build() {
            return new EventConsumer(
                consumerBootstrap, consumerFunction, errorCallback, startupManager, shutdownManager,
                customProperties, enableIdempotencyCheck, enableFaultyHandling, enableReplayHandling,
                idempotencyKeyStore, faultyKeyStore, dlqTopic, errorTopic, maxRetriesPerMessage,
                maxReplaysPerMessage
            );
        }
    }
}
