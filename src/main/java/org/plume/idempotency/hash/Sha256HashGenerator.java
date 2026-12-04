package org.plume.idempotency.hash;

import lombok.NoArgsConstructor;
import org.erdtman.jcs.JsonCanonicalizer;
import org.plume.event.Event;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import static org.plume.serialization.Mapper.OBJECT_MAPPER;

/**
 * Default hash generator implementation using SHA-256 digest.
 *
 * <p> Returns a digest which is the lowercase hexadecimal SHA-256 representation of the UTF-8 bytes from the canonical JSON of the event payload.
 * Metadata are excluded so that replayed or republished event get the same hash as original one.
 *
 * <p> The canonical JSON is obtained by encapsulating payload's Jackson serialization.
 * <br>
 * Follows the <b>JSON Canonicalization Scheme</b> (<a href="https://www.rfc-editor.org/info/rfc8785/">RFC 8785</a>) :
 * <ul>
 *     <li> Creates a canonical (invariant) representation of the data for hashing and cryptographic consistency.
 *     <li> Resistant to special characters, weird formats, sort order.
 * </ul>
 */
@NoArgsConstructor
public class Sha256HashGenerator implements HashGenerator {

    private static final String DIGEST_ALGORITHM = "SHA-256";
    private static final String BASE_KEY = "payload";
    private static final HexFormat HEX_FORMAT = HexFormat.of();


    @Override
    public String hash(Event event) {
        try {
            JsonNode tree = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(event.payload()));

            // Encapsulates payload into a base JSON to convert single-object payload that would otherwise not be parsed.
            ObjectNode node = JsonNodeFactory.instance.objectNode();
            node.set(BASE_KEY, tree);

            JsonCanonicalizer jc = canonicalize(OBJECT_MAPPER.writeValueAsBytes(node));

            return HEX_FORMAT.formatHex(MessageDigest.getInstance(DIGEST_ALGORITHM).digest(jc.getEncodedUTF8()));

        } catch (NoSuchAlgorithmException e) {
            throw new HashDigestException(DIGEST_ALGORITHM + " digest algorithm is not supported:", e);

        } catch (IOException e) {
            throw new HashDigestException("Error retrieving canonical JSON:", e);

        } catch (JacksonException e) {
            throw new HashDigestException("Error serializing payload:", e);
        }
    }

    // Separate method to test canonical output.
    JsonCanonicalizer canonicalize(byte[] node) throws IOException {
        return new JsonCanonicalizer(node);
    }
}
