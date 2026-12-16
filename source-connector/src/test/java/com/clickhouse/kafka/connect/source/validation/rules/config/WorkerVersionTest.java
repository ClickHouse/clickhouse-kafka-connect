package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class WorkerVersionTest {

    @ParameterizedTest
    @CsvSource({"3.9.1, 3, 9", "4.1.0, 4, 1", "3.3.0-SNAPSHOT, 3, 3"})
    void apacheVersionsParse(String raw, int major, int minor) {
        WorkerVersion version = WorkerVersion.parse(raw).orElseThrow();
        assertEquals(major, version.major());
        assertEquals(minor, version.minor());
    }

    @ParameterizedTest
    @CsvSource({"7.9.0-ccs, 3, 9", "8.0.0-ccs, 4, 0", "7.4.1-ce, 3, 4"})
    void confluentVersionsMapToApacheKafka(String raw, int major, int minor) {
        WorkerVersion version = WorkerVersion.parse(raw).orElseThrow();
        assertEquals(major, version.major());
        assertEquals(minor, version.minor());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"unknown", "4", "v4.0.0"})
    void unparseableWorkerVersionCountsAsBelow4(String raw) {
        assertFalse(WorkerVersion.isAtLeast4(raw));
    }

    @Test
    void versionsFrom4AreAtLeast4() {
        assertTrue(WorkerVersion.isAtLeast4("4.0.0"));
        assertTrue(WorkerVersion.isAtLeast4("8.1.0-ccs"));
        assertFalse(WorkerVersion.isAtLeast4("3.9.1"));
    }
}
