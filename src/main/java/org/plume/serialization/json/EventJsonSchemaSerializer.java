package org.plume.serialization.json;


import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.plume.event.Event;

/**
 * Custom {@link Event} serializer class for JSON schemas.
 * Decouples producers & consumers with {@link KafkaJsonSchemaSerializer} in order to :
 *
 * <ul>
 *     <li> Allow custom implementations to be made and change without affecting existing instances.
 *     <li> Provide superclass with the parameterized type reference.
 * </ul>
 *
 * <p> For now, all calls are delegated to the {@link KafkaJsonSchemaSerializer} instance.
 */
public class EventJsonSchemaSerializer extends KafkaJsonSchemaSerializer<Event> {}
