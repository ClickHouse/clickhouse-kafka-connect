package com.clickhouse.kafka.connect.source.plan;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * C11: a catch-up round whose cut makes more than 255 tiles throws {@link IllegalArgumentException}
 * from {@code Plan.of} inside {@link TilePlanner#plan}, so the {@code budget /= 2} retry in {@link
 * CatchUpPlanner#plan} never runs and the exception reaches {@code ConnectorParts.taskConfigs}.
 *
 * <p>Scenario: W = 100,000 (default), so a tile holds at most 90,000 rows: ten 8,192-row granules
 * (81,920 rows). 21 fresh parts of 1,024,000 rows (125 granules each, keys interleaved) are 21.5M
 * rows, under the 21.6M round budget, so the first cut takes all of them: 2,625 granules make 263
 * tiles. The planner must then retry with a smaller cut (or give up) and return at most one plan of
 * at most 255 units, never throw.
 *
 * <p>Fails until C11 is fixed.
 */
class C11RoundOverUnitCapReproTest {

    private static final long W = 100_000;
    private static final long GRANULE_ROWS = 8_192;
    private static final int PARTS = 21;
    private static final int GRANULES_PER_PART = 125;
    private static final List<List<String>> ID = List.of(List.of("id", "UInt64"));

    @Test
    void aCutOfMoreThan255TilesIsRetriedSmallerInsteadOfThrowing() {
        List<Part> parts = new ArrayList<>();
        for (long block = 1; block <= PARTS; block++) {
            String name = "p_" + block + "_" + block + "_0";
            parts.add(
                    new Part(
                            name,
                            "p",
                            block,
                            block,
                            0,
                            GRANULES_PER_PART * GRANULE_ROWS,
                            "h" + name));
        }
        // the parts' keys interleave: in key order, granule g of every part, then g + 1
        List<Mark> marks = new ArrayList<>();
        long key = 0;
        for (int g = 0; g < GRANULES_PER_PART; g++) {
            for (Part part : parts) {
                marks.add(
                        new Mark(
                                part.name(),
                                GRANULE_ROWS,
                                Optional.of(List.of(Long.toString(key++)))));
            }
        }
        Backlog backlog = Backlog.of("p", parts, IntervalSet.empty(), List.of());
        CatchUpPlanner planner = new CatchUpPlanner(1, 1, W);

        Optional<Plan> round;
        try {
            round = planner.plan(backlog, 1, ID, (Collection<Part> cut) -> marksOf(marks, cut));
        } catch (IllegalArgumentException e) {
            fail(
                    "C11: a round cut of "
                            + PARTS * GRANULES_PER_PART * GRANULE_ROWS
                            + " rows in 8,192-row granules throws out of CatchUpPlanner.plan (and"
                            + " so out of taskConfigs) instead of retrying a smaller cut: "
                            + e.getMessage(),
                    e);
            return;
        }
        assertTrue(round.isPresent(), "C11: a half-size cut of the same backlog fits one round");
        assertTrue(
                round.get().units().size() <= Plan.MAX_ROUND_UNITS,
                "C11: a round of " + round.get().units().size() + " units");
    }

    private static List<Mark> marksOf(List<Mark> marks, Collection<Part> cut) {
        Set<String> names = cut.stream().map(Part::name).collect(Collectors.toSet());
        return marks.stream().filter(m -> names.contains(m.part())).collect(Collectors.toList());
    }
}
