package org.plume.event;

import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.plume.event.EventHeaders.*;

/**
 * Event technical metadata.
 *
 * @param uuid Event unique ID.
 * @param correlationId Unique ID for a sequence of events. If event is not published following another event, equals {@code uuid}.
 * @param parentId ID of the parent event, if event is published following the consumption of another event. Optional.
 * @param name Functional name of event in UpperCamelCase. Optional.
 * @param timestamp Event timestamp to RFC-9557 format.
 * @param type Technical {@link Type} of the event.
 * @param source {@link Source} of event emitter.
 * @param identity {@link Identity} of event emitter entity.
 * @param additionalProperties Optional map of params.
 */
public record Metadata(
    @NonNull String uuid,
    @NonNull String correlationId,
    String parentId,
    String name,
    @NonNull Instant timestamp,
    @NonNull Type type,
    @NonNull Source source,
    @NonNull Identity identity,
    Map<String, String> additionalProperties
) implements Serializable {

    public static MetadataBuilder with(String uuid, String correlationId) {
        return new MetadataBuilder(uuid, correlationId);
    }

    public MetadataHeaderBuilder headersTo(ProducerRecord<String, Event> producerRecord) {
        return new MetadataHeaderBuilder(this, producerRecord);
    }

    /**
     * Provided even though most fields are required for simplicity.
     * Metadata is created as part of events and not externally, the code controls its instantiation.
     */
    public static class MetadataBuilder {

        private final String uuid;
        private final String correlationId;
        private String parentId;
        private String name;
        private Instant timestamp;
        private Type type;
        private Source source;
        private Identity identity;
        private Map<String, String> additionalProperties;


        MetadataBuilder(String uuid, String correlationId) {
            this.uuid = uuid;
            this.correlationId = correlationId;
            this.timestamp = Instant.now();
        }


        public MetadataBuilder parentId(String parentId) {
            this.parentId = parentId;
            return this;
        }

        public MetadataBuilder name(String name) {
            this.name = name;
            return this;
        }

        public MetadataBuilder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public MetadataBuilder type(Type type) {
            this.type = type;
            return this;
        }

        public MetadataBuilder source(Source source) {
            this.source = source;
            return this;
        }

        public MetadataBuilder identity(Identity identity) {
            this.identity = identity;
            return this;
        }

        public MetadataBuilder additionalProperties(Map<String, String> additionalProperties) {
            this.additionalProperties = additionalProperties;
            return this;
        }

        public Metadata build() {
            return new Metadata(uuid, correlationId, parentId, name, timestamp,
                type, source, identity, additionalProperties
            );
        }
    }

    /**
     * Sinks metadata fields to record headers.
     */
    @RequiredArgsConstructor
    public static class MetadataHeaderBuilder {

        private final Metadata metadata;
        private final ProducerRecord<String, Event> producerRecord;


        public void sink() {
            producerRecord.headers().add(UUID, metadata.uuid().getBytes());
            producerRecord.headers().add(CORRELATION_ID, metadata.correlationId().getBytes());
            producerRecord.headers().add(TYPE, metadata.type().toString().getBytes());
            producerRecord.headers().add(TIMESTAMP, metadata.timestamp().toString().getBytes());
            producerRecord.headers().add(SOURCE_APP, metadata.source().app().getBytes());
            producerRecord.headers().add(SOURCE_DOMAIN, metadata.source().domain().getBytes());
            producerRecord.headers().add(IDENTITY_IDENTIFIER, metadata.identity().identifier().getBytes());

            addOptionalHeaders();
        }

        private void addOptionalHeaders() {
            Optional.ofNullable(metadata.parentId())
                .ifPresent(val -> producerRecord.headers().add(PARENT_ID, val.getBytes()));

            Optional.ofNullable(metadata.name())
                .ifPresent(val -> producerRecord.headers().add(EVENT_NAME, val.getBytes()));

            Optional.ofNullable(metadata.source().component())
                .ifPresent(val -> producerRecord.headers().add(SOURCE_COMPONENT, val.getBytes()));

            Optional.ofNullable(metadata.additionalProperties())
                .ifPresent(val -> producerRecord.headers().add(ADDITIONAL_PROPERTIES, val.toString().getBytes()));
        }
    }
}
