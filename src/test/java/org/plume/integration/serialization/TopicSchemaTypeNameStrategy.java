package org.plume.integration.serialization;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.serializers.subject.strategy.SubjectNameStrategy;

import java.util.Map;

/**
 * Custom subject naming strategy for when multiple schema types are registered for a same topic (AVRO, JSON...).
 *
 * <p> For any messages published to &lt;topic&gt;, the schema of the message key is registered under
 * the subject name &lt;topic&gt;-key-&lt;schema_type&gt;, and the message value is registered
 * under the subject name &lt;topic&gt;-value-&lt;schema_type&gt;.
 *
 * <p> Schema type is lowercased.
 *
 * <p> Ex : {@code test-topic-value-avro, test-topic-value-json}.
 */
public class TopicSchemaTypeNameStrategy implements SubjectNameStrategy {

    @Override
    public void configure(Map<String, ?> config) {}

    // Forces deserializer to load schema before resolving subject name.
    // See call to AbstractKafkaSchemaSerDe.strategyUsesSchema() in AbstractKafkaJsonSchemaDeserializer.deserialize().
    @Override
    public boolean usesSchema() {
        return true;
    }

    @Override
    public String subjectName(String topic, boolean isKey, ParsedSchema schema) {
        if (topic == null) {
            return null;
        }
        String kv = isKey ? "key" : "value";
        return String.format("%s-%s-%s", topic, kv, schema.schemaType().toLowerCase());
    }
}
