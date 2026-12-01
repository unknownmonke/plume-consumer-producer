package org.plume.idempotency.hash;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

public class Sha256HashGeneratorTest {

    private static final String INPUT_DIR = "src/test/resources/input/";
    private static final String OUTPUT_DIR = "src/test/resources/output/";

    private final Sha256HashGenerator generator = new Sha256HashGenerator();


    /**
     * Uses examples from spec documentation & open source libraries.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "hash_ex_1.json",
        "hash_ex_2.json"
    })
    void canonicalize_should_follow_rfc_8785(String filename) throws IOException {

        byte[] input = Files.readAllBytes(Paths.get(INPUT_DIR + filename));
        byte[] output = Files.readAllBytes(Paths.get(OUTPUT_DIR + filename));

        byte[] actualOutput = generator.canonicalize(input).getEncodedUTF8();

        assertThat(actualOutput).isEqualTo(output);
    }
}
