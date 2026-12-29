package com.clickhouse.kafka.connect.source.clickhouse;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadShape;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/**
 * C27: a DateTime64 cut literal takes its fractional digits from the default FORMAT locale, so on a
 * worker whose locale uses non-Latin digits the read guard rejects the literal and stops the task.
 *
 * <p>Scenario: the default FORMAT locale is {@code ar-EG}; the metadata reader turns the mark value
 * {@code 1792888200500000000} of a {@code DateTime64(3)} sort key into a cut literal, and a tile
 * bounded by that literal goes through the same read checks the reader runs.
 *
 * <p>Fails until C27 is fixed.
 */
class C27DateTime64LocaleDigitsReproTest {

    private static final Locale NON_LATIN_DIGITS = Locale.forLanguageTag("ar-EG");
    private static final String MARK_NANOS = "1792888200500000000";
    private static final String EXPECTED = "1792888200.500000000";

    private static final List<Column> COLUMNS =
            List.of(
                    new Column("ts", "DateTime64(3)", "", "", true),
                    new Column("v", "UInt64", "", "", false));

    private static final CheckedQuery QUERY =
            CheckedQuery.of("shop", "events", ReadShape.of(COLUMNS), List.of("ts"));

    @Test
    void aDateTime64CutLiteralIsAsciiUnderANonLatinDigitLocale() {
        Locale before = Locale.getDefault(Locale.Category.FORMAT);
        String literal;
        try {
            Locale.setDefault(Locale.Category.FORMAT, NON_LATIN_DIGITS);
            literal = KeyLiterals.of(KeyColumnType.of("DateTime64(3)"), MARK_NANOS).orElseThrow();
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, before);
        }
        ReadUnit tile =
                ReadUnit.tile(
                        "202610",
                        IntervalSet.of(1),
                        List.of("ts"),
                        KeyRange.between(List.of(literal), false, List.of()),
                        null);
        assertDoesNotThrow(
                () -> QUERY.statement(tile),
                "C27: the read guard stops the task on a DateTime64 cut literal built under "
                        + NON_LATIN_DIGITS
                        + ": "
                        + literal);
        assertEquals(
                EXPECTED,
                literal,
                "C27: the DateTime64 cut literal has localized fractional digits");
    }
}
