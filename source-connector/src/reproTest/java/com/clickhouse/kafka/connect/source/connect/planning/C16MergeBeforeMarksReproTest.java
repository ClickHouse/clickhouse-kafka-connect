package com.clickhouse.kafka.connect.source.connect.planning;

import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.connect.FakeOffsets;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rules.table.FakeMetadata;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * C16: when the parts listed for snapshot planning merge before the marks query runs, the marks
 * query finds none of their names, and the planner plans one tile of the whole partition with an
 * estimate of 0 rows, which no row limit stops and which is read in parallel with other units.
 *
 * <p>Scenario: partition {@code all} has parts {@code all_1_1_0} and {@code all_2_2_0} of 100 rows
 * each when {@link SnapshotPlanning} lists them; they merge into {@code all_1_2_1} before {@link
 * MetadataSource#marks} runs, as {@code mergeTreeIndex} does on 25.8 for merged-away part names.
 *
 * <p>Fails until C16 is fixed.
 */
class C16MergeBeforeMarksReproTest {

    private static final String TABLE = "shop.orders";
    private static final long PART_ROWS = 100;
    private static final long MAX_ROWS = 1_000;

    private final FakeMetadata fake = new FakeMetadata();
    private final FakeOffsets offsets = new FakeOffsets();

    private static Part part(String name, long min, long max, int level, long rows) {
        return new Part(name, "all", min, max, level, rows, "h" + name);
    }

    @Test
    void aMergeBeforeTheMarksQueryNeverPlansAZeroEstimateTile() {
        fake.parts.add(part("all_1_1_0", 1, 1, 0, PART_ROWS));
        fake.parts.add(part("all_2_2_0", 2, 2, 0, PART_ROWS));
        fake.marks.add(new Mark("all_1_1_0", PART_ROWS, Optional.of(List.of("1"))));
        fake.marks.add(new Mark("all_2_2_0", PART_ROWS, Optional.of(List.of("500"))));
        long listedRows = 2 * PART_ROWS;

        List<Plan> plans;
        try {
            plans = planning(new MergesBeforeMarks(fake)).plans();
        } catch (SourceConnectorException refusedWithAReason) {
            return;
        }
        long estimated =
                plans.stream()
                        .flatMap(p -> p.units().stream())
                        .mapToLong(PlanUnit::estimatedRows)
                        .sum();
        if (estimated != listedRows) {
            fail(
                    "C16: the parts merged between the parts listing and the marks query, and the"
                            + " snapshot plan estimates "
                            + estimated
                            + " rows for a closed set of "
                            + listedRows
                            + " rows: "
                            + plans);
        }
    }

    private SnapshotPlanning planning(MetadataSource metadata) {
        return new SnapshotPlanning(
                metadata,
                new PlanAdoption(TABLE, offsets, ms -> {}),
                Validators.builtIn(),
                MAX_ROWS,
                partition -> List.of(),
                partition -> Optional.empty(),
                partition -> IntervalSet.empty());
    }

    // the table's parts merge into one just before the marks query runs, once
    private static final class MergesBeforeMarks implements MetadataSource {
        private final FakeMetadata table;
        private boolean merged;

        MergesBeforeMarks(FakeMetadata table) {
            this.table = table;
        }

        @Override
        public List<Mark> marks(Collection<Part> parts, int keyColumns) {
            if (!merged) {
                merged = true;
                table.parts.clear();
                table.parts.add(part("all_1_2_1", 1, 2, 1, 2 * PART_ROWS));
                table.marks.clear();
                table.marks.add(new Mark("all_1_2_1", PART_ROWS, Optional.of(List.of("1"))));
                table.marks.add(new Mark("all_1_2_1", PART_ROWS, Optional.of(List.of("500"))));
            }
            return table.marks(parts, keyColumns);
        }

        @Override
        public TableSnapshot snapshot() {
            return table.snapshot();
        }

        @Override
        public TableSnapshot eligibility() {
            return table.eligibility();
        }

        @Override
        public List<Part> activeParts() {
            return table.activeParts();
        }

        @Override
        public long rowsInBlock(String partition, long block) {
            return table.rowsInBlock(partition, block);
        }

        @Override
        public List<List<String>> sortKey() {
            return table.sortKey();
        }
    }
}
