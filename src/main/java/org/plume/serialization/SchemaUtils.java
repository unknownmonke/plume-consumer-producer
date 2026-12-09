package org.plume.serialization;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.plume.event.Event;
import org.plume.serialization.avro.RecordData;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.stream.Collectors;

@Slf4j
public final class SchemaUtils {

    public final static RecordData DATA_INSTANCE = new RecordData();

    private final static String EVENT_SCHEMA_JSON_PATH = "/event.json";
    private final static String EVENT_SCHEMA_AVRO_PATH = "/event.avsc";

    static {
        // Matches defined logical type.
        DATA_INSTANCE.addLogicalTypeConversion(new TimeConversions.TimestampNanosConversion());
    }

    public static Schema getAvroSchema() {
        String schemaStr = readSchema(SchemaType.AVRO);
        Schema.Parser parser = new Schema.Parser();
        return parser.parse(schemaStr);
    }

    public static ParsedSchema getParsedSchema(SchemaType type) {
        String schema = readSchema(type);

        return switch (type) {
            case AVRO -> new AvroSchema(getAvroSchema());
            case JSON -> new JsonSchema(schema);
        };
    }

    private static String readSchema(SchemaType type) {
        String schemaPath = switch (type) {
            case AVRO -> EVENT_SCHEMA_AVRO_PATH;
            case JSON -> EVENT_SCHEMA_JSON_PATH;
        };

        try (InputStream inputStream = Event.class.getResourceAsStream(schemaPath)) {
            String result = null;

            if (inputStream != null) {
                result = new BufferedReader(new InputStreamReader(inputStream))
                    .lines()
                    .collect(Collectors.joining("\n"));
            }
            return result;

        } catch (IOException e) {
            log.error("Error reading event schema file: ", e);
            return null;
        }
    }
}
