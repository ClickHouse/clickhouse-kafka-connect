package com.clickhouse.kafka.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.clickhouse.kafka.connect.sink.ClickHouseSinkTask;
import com.clickhouse.kafka.connect.sink.Version;
import org.junit.jupiter.api.Test;

public class ClickHouseSinkConnectorVersionTest {

    // Kafka Connect 4.1+ (KIP-891) parses version() as a Maven version range. These characters
    // are range delimiters, so a version that contains them fails worker config validation.
    private static final String VERSION_RANGE_CHARS = "[](),";

    @Test
    public void connectorVersionIsTheArtifactVersion() {
        assertEquals(Version.ARTIFACT_VERSION, new ClickHouseSinkConnector().version());
    }

    @Test
    public void taskVersionMatchesConnectorVersion() {
        assertEquals(new ClickHouseSinkConnector().version(), new ClickHouseSinkTask().version());
    }

    @Test
    public void connectorVersionIsAValidPluginVersion() {
        String version = new ClickHouseSinkConnector().version();
        assertNotNull(version);
        assertFalse(version.isBlank(), "version must not be blank");
        for (char c : VERSION_RANGE_CHARS.toCharArray()) {
            assertFalse(
                    version.indexOf(c) >= 0,
                    "version '" + version + "' must not contain version-range character '" + c + "'");
        }
    }
}
