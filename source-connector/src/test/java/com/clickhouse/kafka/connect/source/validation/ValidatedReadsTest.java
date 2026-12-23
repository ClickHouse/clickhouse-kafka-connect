package com.clickhouse.kafka.connect.source.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadRow;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.RowId;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ValidatedReadsTest {

    private static final ReadUnit TILE =
            ReadUnit.tile(
                    "202610", IntervalSet.parse("1-10,12"), List.of("id"), KeyRange.all(), null);

    private static ReadRow row(long block, long offset, String part) {
        return new ReadRow(RowId.of("202610", block, offset), part, List.of());
    }

    @Test
    void coveredWhenEveryRequiredBlockIsInAPresentPart() {
        ReadResult result =
                CheckedReads.check(
                        TILE,
                        List.of(row(3, 0, "202610_1_10_1")),
                        Set.of("202610_1_10_1", "202610_12_12_0"));
        assertTrue(result.isComplete());
        assertEquals(1, result.rows().size());
    }

    @Test
    void partsThatReturnedRowsCountAsPresent() {
        // the part that answered was merged just before the read, so it isn't a marker yet
        ReadResult result =
                CheckedReads.check(
                        TILE, List.of(row(12, 0, "202610_1_12_2")), Set.of("202610_1_10_1"));
        assertTrue(result.isComplete());
    }

    @Test
    void malformedPartNameIsAnIdentityConflict() {
        assertThrows(
                IdentityConflictException.class,
                () -> CheckedReads.check(TILE, List.of(row(3, 0, "not-a-part")), Set.of()));
        assertThrows(
                IdentityConflictException.class,
                () -> CheckedReads.check(TILE, List.of(), Set.of("202610_x_y_0")));
    }

    @Test
    void partThatSentManyRowsCountsOnce() {
        List<ReadRow> rows = new java.util.ArrayList<>();
        for (int offset = 0; offset < 1_000; offset++) {
            rows.add(row(3, offset, "202610_1_10_1"));
        }
        ReadResult many = CheckedReads.check(TILE, rows, Set.of());
        ReadResult one = CheckedReads.check(TILE, List.of(row(3, 0, "202610_1_10_1")), Set.of());
        assertEquals(one.missing(), many.missing());
        assertEquals(IntervalSet.of(12), many.missing());
    }

    @Test
    void missingBlocksAreReported() {
        ReadResult result = CheckedReads.check(TILE, List.of(), Set.of("202610_1_5_1"));
        assertFalse(result.isComplete());
        assertEquals(IntervalSet.parse("6-10,12"), result.missing());
    }

    @Test
    void rowOutsideItsPartRangeIsARangeCheck() {
        assertThrows(
                IncompleteReadException.class,
                () -> CheckedReads.check(TILE, List.of(row(7, 0, "202610_1_5_1")), Set.of()));
    }

    @Test
    void duplicateRowIdentityIsAnIdentityConflict() {
        assertThrows(
                IdentityConflictException.class,
                () ->
                        CheckedReads.check(
                                TILE,
                                List.of(row(3, 4, "202610_1_10_1"), row(3, 4, "202610_1_10_1")),
                                Set.of()));
    }

    @Test
    void rowOfABlockTheUnitDoesNotOwnIsAnIdentityConflict() {
        assertThrows(
                IdentityConflictException.class,
                () -> CheckedReads.check(TILE, List.of(row(11, 0, "202610_11_11_0")), Set.of()));
    }

    @Test
    void freshPartWithoutRowsIsMissing() {
        ReadUnit fresh = ReadUnit.freshPart("202611", "202611_42_42_0", 42);
        ReadResult result = CheckedReads.check(fresh, List.of(), Set.of());
        assertEquals(IntervalSet.of(42), result.missing());
    }

    @Test
    void freshPartRowsProveThePart() {
        ReadUnit fresh = ReadUnit.freshPart("202611", "202611_42_42_0", 42);
        ReadRow row = new ReadRow(RowId.of("202611", 42, 0), "202611_42_42_0", List.of());
        assertTrue(CheckedReads.check(fresh, List.of(row), Set.of()).isComplete());
    }

    @Test
    void rowsOfAnotherPartitionAreAnIdentityConflict() {
        ReadRow other = new ReadRow(RowId.of("202611", 3, 0), "202611_3_3_0", List.of());
        assertThrows(
                IdentityConflictException.class,
                () -> CheckedReads.check(TILE, List.of(other), Set.of()));
    }

    @Test
    void aPartNameWithAnOverlongBlockNumberStops() {
        assertThrows(
                IdentityConflictException.class,
                () ->
                        CheckedReads.check(
                                TILE,
                                List.of(),
                                Set.of("202610_99999999999999999999_99999999999999999999_0")));
    }
}
