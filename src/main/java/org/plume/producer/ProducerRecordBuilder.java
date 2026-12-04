package org.plume.producer;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.plume.event.Event;
import org.plume.event.Metadata;
import org.plume.idempotency.hash.HashGenerator;

import java.util.List;
import java.util.Optional;

import static org.plume.event.EventHeaders.*;

@RequiredArgsConstructor
public class ProducerRecordBuilder {

    private final HashGenerator hashGenerator;

    public ProducerRecord<String, Event> buildRecord(String topic, String key, Event event) {
        return buildRecord(topic, key, event, null, null);
    }

    public ProducerRecord<String, Event> buildRecord(String topic, String key, Event event,
                                                     List<? extends Header> headers) {
        return buildRecord(topic, key, event, null, headers);
    }

    public ProducerRecord<String, Event> buildRecord(String topic, String key, Event event,
                                                     Integer partition, List<? extends Header> headers) {

        ProducerRecord<String, Event> producerRecord = Optional.ofNullable(partition)
            .map((p) -> new ProducerRecord<>(topic, p, key, event))
            .orElse(new ProducerRecord<>(topic, key, event));

        addHeaders(event.metadata(), producerRecord);

        Optional.ofNullable(headers)
            .ifPresent(hds ->
                hds.forEach(header -> producerRecord.headers().add(header))
            );
        return producerRecord;
    }

    /**
     * Adds record headers in-place.
     */
    private void addHeaders(Metadata metadata, ProducerRecord<String, Event> producerRecord) {

        // General headers.
        producerRecord.headers().add(KEY, producerRecord.key() == null ? null : producerRecord.key().getBytes());
        producerRecord.headers().add(PARTITION, producerRecord.partition() == null ? null : producerRecord.partition().toString().getBytes());
        producerRecord.headers().add(TOPIC, producerRecord.topic().getBytes());
        producerRecord.headers().add(IDEMPOTENCY_KEY, hashGenerator.hash(producerRecord.value()).getBytes());

        // Event metadata.
        metadata.headersTo(producerRecord).sink();
    }
}
