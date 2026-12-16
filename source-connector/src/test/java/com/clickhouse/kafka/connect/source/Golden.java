package com.clickhouse.kafka.connect.source;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Compares output with a file under {@code src/test/resources/golden}. The files pin behaviour that
 * a refactor must not change; {@code GOLDEN_UPDATE=1} rewrites them from the current code.
 */
public final class Golden {

    private static final Path DIR = Path.of("src/test/resources/golden");

    private Golden() {}

    public static void assertMatches(String name, String actual) {
        assertFileMatches(DIR.resolve(name), actual);
    }

    /** {@code file} holds {@code actual}; {@code GOLDEN_UPDATE=1} rewrites it first. */
    public static void assertFileMatches(Path file, String actual) {
        String name = file.getFileName().toString();
        try {
            if ("1".equals(System.getenv("GOLDEN_UPDATE"))) {
                Files.createDirectories(file.getParent());
                Files.writeString(file, actual, StandardCharsets.UTF_8);
            }
            assertEquals(Files.readString(file, StandardCharsets.UTF_8), actual, name);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
