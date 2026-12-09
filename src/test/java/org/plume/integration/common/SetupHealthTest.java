package org.plume.integration.common;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.support.ParameterDeclarations;
import org.plume.event.Event;
import org.plume.serialization.SchemaType;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.plume.event.TestEventFactory.buildTestEvent;

public class SetupHealthTest extends AbstractIT {

    protected static class SchemaArgumentsProvider implements ArgumentsProvider {
        @Override
        public @NonNull Stream<? extends Arguments> provideArguments(@NonNull ParameterDeclarations parameterDeclarations,
                                                                     @NonNull ExtensionContext context) {
            return Stream.of(
                Arguments.of(SchemaType.AVRO, EVENT_SUBJECT_NAME_AVRO),
                Arguments.of(SchemaType.JSON, EVENT_SUBJECT_NAME_JSON)
            );
        }
    }

    @Test
    void should_init_cluster() throws ExecutionException, InterruptedException {

        // Verifies container is running.
        assert KAFKA_CONTAINER.isRunning();

        // Verifies producer is up.
        producer.send(new ProducerRecord<>(TOPIC, "key", buildTestEvent())).get();

        // Verifies consumer is up.
        consumer.subscribe(Collections.singletonList(TOPIC));

        ConsumerRecords<String, Event> records = consumer.poll(Duration.ofSeconds(5));
        assert records.count() > 0;

        // Verifies admin client is up.
        Set<String> topics = adminClient.listTopics().names().get();
        assert topics.contains(TOPIC);
    }

    @Test
    void should_init_schema_registry() {
        assert SCHEMA_REGISTRY_CONTAINER.isRunning();
    }

    @ParameterizedTest
    @ArgumentsSource(SchemaArgumentsProvider.class)
    void should_register_schema(SchemaType type, String subject) throws IOException, RestClientException {

        RegisterSchemaResponse response = registerSchemaWithResponse(type, subject);
        ParsedSchema parsedSchema = schemaRegistryClient.getSchemaBySubjectAndId(subject, response.getId());

        assertThat(parsedSchema).isNotNull();
        assertThat(parsedSchema.schemaType()).isEqualTo(type.name());
    }
}
