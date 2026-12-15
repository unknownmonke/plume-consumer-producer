package org.plume.serialization;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Deserializer;
import org.plume.event.Event;
import org.plume.event.EventFactory;
import tools.jackson.core.JacksonException;

import static org.plume.serialization.Mapper.OBJECT_MAPPER;

/**
 * Direct deserializer for {@link Event} class.
 *
 * <p> Does not rely on any schema and attempts to deserialize bytes directly into POJO.
 */
@Slf4j
public class EventDeserializer implements Deserializer<Event> {

    @Override
    public Event deserialize(String topic, byte[] data) {
        try {
            return OBJECT_MAPPER.readValue(data, Event.class);

        } catch (JacksonException e) {
            log.error("Event POJO deserialization failed for topic: {} - {}", topic, e.getMessage());

            return EventFactory.buildDeserializationError(
                String.format("Event POJO deserialization failure: %s", e.getMessage()), e, data);
        }
    }
}
