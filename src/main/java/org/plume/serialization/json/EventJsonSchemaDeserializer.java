package org.plume.serialization.json;


import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializerConfig;
import lombok.extern.slf4j.Slf4j;
import org.plume.event.Event;
import org.plume.event.EventFactory;

import java.util.Map;

/**
 * Custom {@link Event} deserializer class for JSON schemas.
 * Decouples producers & consumers with {@link KafkaJsonSchemaDeserializer} in order to :
 *
 * <ul>
 *     <li> Allow custom implementations to be made and change without affecting existing instances.
 *     <li> Provide superclass with the parameterized type reference so that events are not deserialized to a generic {@code LinkedHashMap}.
 * </ul>
 *
 * <p> For now, all calls are delegated to the {@link KafkaJsonSchemaDeserializer} instance.
 */
@Slf4j
public class EventJsonSchemaDeserializer extends KafkaJsonSchemaDeserializer<Event> {

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        configure(new KafkaJsonSchemaDeserializerConfig(configs), Event.class);
    }

    @Override
    public Event deserialize(String topic, byte[] data) {
        try {
            return super.deserialize(topic, data);

        } catch (Exception e) {
            log.error("Event schema validation failed for topic: {} - {}", topic, e.getMessage());

            return EventFactory.buildDeserializationError(
                String.format("Event schema validation failure: %s", e.getMessage()), e, data);
        }
    }
}
