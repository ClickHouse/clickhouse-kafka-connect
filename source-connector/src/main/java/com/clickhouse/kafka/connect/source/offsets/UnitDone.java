package com.clickhouse.kafka.connect.source.offsets;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The value of a delivered tile. It names its plan by hash; a unit of a single record carries the
 * plan itself, because one record can carry only one offset.
 */
public final class UnitDone {

    private static final Set<String> FIELDS = Set.of("ph", "rows", "pp");

    private final String planHash;
    private final long rows;
    private final PlanEntry inlinePlan; // null unless the unit had one record

    private UnitDone(String planHash, long rows, PlanEntry inlinePlan) {
        this.planHash = planHash;
        this.rows = rows;
        this.inlinePlan = inlinePlan;
    }

    public static UnitDone of(String planHash, long rows) {
        return new UnitDone(planHash, rows, null);
    }

    public static UnitDone withInlinePlan(PlanEntry plan, long rows) {
        return new UnitDone(plan.hash(), rows, plan);
    }

    public static UnitDone from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        OffsetValues.status(key, value, OffsetValues.DONE);
        long rows = OffsetValues.number(key, value, "rows");
        String planHash = OffsetValues.string(key, value, "ph");
        if (value.containsKey("pp")) {
            PlanEntry plan = PlanEntry.parse(key, OffsetValues.string(key, value, "pp"));
            plan.checkMatches(key, planHash);
            return withInlinePlan(plan, rows);
        }
        return of(planHash, rows);
    }

    public String planHash() {
        return planHash;
    }

    public long rows() {
        return rows;
    }

    public Optional<PlanEntry> inlinePlan() {
        return Optional.ofNullable(inlinePlan);
    }

    public Map<String, Object> toOffset() {
        Map<String, Object> value = OffsetValues.value(OffsetValues.DONE);
        value.put("ph", planHash);
        value.put("rows", rows);
        if (inlinePlan != null) {
            value.put("pp", inlinePlan.json());
        }
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof UnitDone)) {
            return false;
        }
        UnitDone other = (UnitDone) o;
        // an inline plan's hash is planHash, so presence is all that's left to compare
        return rows == other.rows
                && planHash.equals(other.planHash)
                && (inlinePlan == null) == (other.inlinePlan == null);
    }

    @Override
    public int hashCode() {
        return Objects.hash(planHash, rows);
    }

    @Override
    public String toString() {
        return "done " + rows + " rows of plan " + planHash;
    }
}
