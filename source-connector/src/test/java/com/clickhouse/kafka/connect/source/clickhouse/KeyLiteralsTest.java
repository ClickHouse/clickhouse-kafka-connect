package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class KeyLiteralsTest {

    private static Optional<String> literal(String type, String value) {
        return KeyLiterals.of(KeyColumnType.of(type), value);
    }

    @Test
    void numbersAreWrittenBare() {
        assertEquals(Optional.of("42"), literal("UInt64", "42"));
        assertEquals(Optional.of("-1.50"), literal("Decimal(9, 2)", "-1.50"));
        assertEquals(Optional.of("1e+30"), literal("Float64", "1e+30"));
    }

    @Test
    void nanAndInfinityAreNoCutValues() {
        assertEquals(Optional.empty(), literal("Float64", "nan"));
        assertEquals(Optional.empty(), literal("Float64", "inf"));
        assertEquals(Optional.empty(), literal("Float64", "-inf"));
    }

    @Test
    void everythingElseIsQuotedWithItsQuotesAndBackslashesEscaped() {
        assertEquals(Optional.of("'it\\'s a \\\\ path'"), literal("String", "it's a \\ path"));
        assertEquals(Optional.of("'2026-10-01'"), literal("Date32", "2026-10-01"));
        // a date-time is cut on its epoch, never its printed time
        assertEquals(Optional.empty(), literal("DateTime", "2026-10-01 08:26:54"));
        assertEquals(Optional.of("''"), literal("LowCardinality(String)", ""));
    }

    @Test
    void typesNotCutOnHaveNoLiteral() {
        assertEquals(Optional.empty(), literal("Array(UInt8)", "[1]"));
        assertEquals(Optional.empty(), literal("FixedString(3)", "ab"));
        assertEquals(Optional.empty(), literal("String", null));
    }

    @Test
    void dateTimesAreCutOnTheirEpochSoADaylightSavingFoldStaysInOrder() {
        assertEquals(Optional.of("1792888200"), literal("DateTime('Europe/Berlin')", "1792888200"));
        assertEquals(
                Optional.of("1792888200.500000000"),
                literal("DateTime64(3, 'Europe/Berlin')", "1792888200500000000"));
        assertEquals(Optional.of("-1.250000000"), literal("DateTime64(3)", "-1250000000"));
        assertEquals(Optional.of("'2026-10-25'"), literal("Date", "2026-10-25"));
    }
}
