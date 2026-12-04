package org.plume.idempotency.hash;

import lombok.NoArgsConstructor;
import org.apache.kafka.common.errors.SerializationException;
import org.plume.event.Event;
import tools.jackson.core.JacksonException;

import java.util.Base64;
import java.util.Base64.Encoder;

import static org.plume.serialization.Mapper.OBJECT_MAPPER;

/**
 * Default hash generator implementation using Base64 encoding.
 *
 * <p> This generator should not be used for the following reasons :
 *
 * <ul>
 *     <li> Reversible : Exposes payload, including decrypted CSFLE fields.
 *     <li> Unbounded : Adds to payload size.
 *     <li> Sensitive to property order : 2 identical payloads could have a different hash.
 * </ul>
 *
 * <p> Instead, the {@link Sha256HashGenerator} implementation produces a canonical invariant SHA-256 hash
 * that follows RFC-8785.
 *
 * <p> Marked as deprecated but kept to be used as example.
 */
@Deprecated
@NoArgsConstructor
public class Base64HashGenerator implements HashGenerator {

    private final Encoder ENCODER = Base64.getEncoder();

    @Override
    public String hash(Event event) {
        try {
            byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(event.payload());
            return ENCODER.encodeToString(bytes);

        } catch (JacksonException e) {
            throw new SerializationException("Error generating Base64 hash", e);
        }
    }
}
