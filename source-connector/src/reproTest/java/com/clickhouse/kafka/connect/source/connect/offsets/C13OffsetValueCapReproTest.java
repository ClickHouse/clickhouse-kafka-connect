package com.clickhouse.kafka.connect.source.connect.offsets;

import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.plan.TilePlanner;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * C13: offset values are written above the 256 KiB cap that every decode enforces, so a committed
 * value stops the task on every restart, and the planner's size estimate counts characters, not the
 * UTF-8 bytes of non-ASCII key literals, so it cuts plans that can't be stored.
 *
 * <p>Scenarios: (1) the incremental start entry of a table with 10,000 partitions, encoded with no
 * size check and then refused by {@code decodeStart}; (2) a partition whose string sort key is CJK
 * text, planned by {@link TilePlanner} into plans whose entries are over the cap, which {@link
 * StoredPlan#of} then refuses with an uncaught {@code IllegalArgumentException} (the slice path) or
 * the plan rules refuse (the snapshot path).
 *
 * <p>Fails until C13 is fixed.
 */
class C13OffsetValueCapReproTest {

    private static final long W = 1_000;
    private static final int PARTITIONS = 10_000;
    private static final int CJK_KEY_CHARS = 60;
    private static final int MARKS = 3_000;

    // a value the codec writes must be one it reads back: refusing to write it is the other answer
    @Test
    void aStartEntryTheTaskCommitsIsOneItCanReadBack() {
        Map<String, IntervalSet> present = new TreeMap<>();
        for (int p = 0; p < PARTITIONS; p++) {
            present.put(String.format("2026%05d", p), IntervalSet.range(p * 10L + 1, p * 10L + 5));
        }
        StartSet start = StartSet.of(present);
        Map<String, Object> key = OffsetKeys.start("db.t");
        Map<String, Object> value;
        try {
            value = OffsetCodec.encode(start);
        } catch (SourceConnectorException refusedWithAReason) {
            return;
        }
        try {
            OffsetCodec.decodeStart(key, value);
        } catch (IdentityConflictException e) {
            fail(
                    "C13: the start entry of "
                            + PARTITIONS
                            + " partitions was encoded at "
                            + OffsetCodec.serializedBytes(value)
                            + " bytes with no size check, and decoding it stops the task: "
                            + e.getMessage());
        }
    }

    // every plan the planner cuts must be storable: its entry is at most the offset cap
    @Test
    void plansOfNonAsciiKeysFitTheOffsetCap() {
        String prefix = "鍵".repeat(CJK_KEY_CHARS - 5);
        List<Mark> marks = new ArrayList<>();
        for (int k = 0; k < MARKS; k++) {
            String literal = "'" + prefix + String.format("%05d", k) + "'";
            marks.add(new Mark("all_1_10_1", 900, Optional.of(List.of(literal))));
        }
        List<Plan> plans =
                new TilePlanner(W)
                        .plan(
                                "all",
                                Plan.SNAPSHOT_SWEEP,
                                IntervalSet.parse("1-10"),
                                List.of(List.of("s", "String")),
                                marks,
                                Map.of());
        for (Plan plan : plans) {
            long bytes = OffsetCodec.planEntryBytes(plan);
            if (bytes > OffsetCodec.MAX_VALUE_BYTES) {
                fail(
                        "C13: plan "
                                + plan.index()
                                + " of "
                                + plan.units().size()
                                + " units of "
                                + CJK_KEY_CHARS
                                + "-character CJK keys is "
                                + bytes
                                + " bytes, over the "
                                + OffsetCodec.MAX_VALUE_BYTES
                                + "-byte cap; the planner's estimate counts characters, not UTF-8"
                                + " bytes");
            }
        }
    }
}
