package org.plume.serialization.avro;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.plume.event.Event;
import org.plume.event.EventFactory;
import org.plume.serialization.SchemaUtils;

import java.io.IOException;

import static org.plume.serialization.SchemaUtils.DATA_INSTANCE;

/**
 * Custom {@link Event} deserializer class for Avro schemas.
 *
 * <p> Does not rely on Confluent's {@link io.confluent.kafka.serializers.KafkaAvroDeserializer KafkaAvroDeserializer} and implements its own logic
 * as Java record SerDes are not supported natively.
 */
@Slf4j
public class EventAvroDeserializer implements Deserializer<Event> {

    @Override
    public Event deserialize(String topic, byte[] data) {
        return deserialize(topic, null, data);
    }

    @Override
    public Event deserialize(String topic, Headers headers, byte[] data) {
        Schema schema = SchemaUtils.getAvroSchema();
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(data, null);
        RecordDatumReader<Event> reader = new RecordDatumReader<>(schema, DATA_INSTANCE);

        try {
            return reader.read(null, decoder);

        } catch (IOException e) {
            throw new RuntimeException(e);

        } catch (Exception e) {
            log.error("Event schema validation failed for topic: {} - {}", topic, e.getMessage());

            return EventFactory.buildDeserializationError(
                String.format("Event schema validation failure: %s", e.getMessage()), e, data);
        }
    }
}
