package org.plume.serialization.json;


import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializerConfig;
import org.plume.event.Event;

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
public class EventJsonSchemaDeserializer extends KafkaJsonSchemaDeserializer<Event> {

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        configure(new KafkaJsonSchemaDeserializerConfig(configs), Event.class);
    }
}
