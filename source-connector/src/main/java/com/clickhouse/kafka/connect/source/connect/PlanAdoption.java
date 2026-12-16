package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * Finds the plans a sweep already committed, so the connector keeps them instead of planning again
 * (a committed plan is frozen). Connect can't list offsets, so every unit key of a plan is probed.
 */
final class PlanAdoption {

    private final String table;
    private final OffsetStorageReader offsets;

    PlanAdoption(String table, OffsetStorageReader offsets) {
        this.table = table;
        this.offsets = offsets;
    }

    /**
     * The committed plans of a partition's sweep, by plan index, or empty when none is committed.
     *
     * @throws IdentityConflictException if the committed plans don't cover the whole key: a plan of
     *     the sweep was never committed and can't be planned again identically
     */
    Optional<List<Plan>> committed(String partition, int sweep) {
        // every index: the first unit committed can belong to any plan of the sweep
        List<Plan> plans = new ArrayList<>();
        boolean gap = false;
        for (int index = 0; index < Plan.MAX_PLANS_PER_SWEEP; index++) {
            Optional<Plan> plan = committedPlan(partition, sweep, index);
            if (plan.isPresent()) {
                gap |= plans.size() != index;
                plans.add(plan.get());
            }
        }
        if (plans.isEmpty()) {
            return Optional.empty();
        }
        if (gap || !coversTheWholeKey(plans)) {
            throw new IdentityConflictException(
                    "partition "
                            + partition
                            + " sweep "
                            + sweep
                            + " has "
                            + plans.size()
                            + " committed plan(s) that don't cover the whole key; a plan of it"
                            + " was never committed");
        }
        return Optional.of(plans);
    }

    private Optional<Plan> committedPlan(String partition, int sweep, int index) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (int unit = 0; unit < Plan.MAX_UNITS; unit++) {
            keys.add(OffsetKeys.unit(table, partition, sweep, index, unit));
        }
        Map<Map<String, Object>, Map<String, Object>> found = offsets.offsets(keys);
        StoredPlan plan = null;
        for (Map<String, Object> key : keys) {
            Map<String, Object> value = found.get(key);
            if (value == null) {
                continue;
            }
            OffsetCodec.DecodedUnit unit = OffsetCodec.decodeUnit(key, value);
            if (plan == null) {
                plan = unit.inlinePlan().orElseGet(() -> storedPlan(partition, sweep, index, unit));
            }
            if (!plan.hash().equals(unit.unit().planHash())) {
                throw new IdentityConflictException(
                        "two committed plans for partition "
                                + partition
                                + " sweep "
                                + sweep
                                + " plan "
                                + index
                                + ": "
                                + plan.hash()
                                + " and "
                                + unit.unit().planHash());
            }
        }
        return Optional.ofNullable(plan).map(StoredPlan::plan);
    }

    private StoredPlan storedPlan(
            String partition, int sweep, int index, OffsetCodec.DecodedUnit unit) {
        Map<String, Object> key =
                OffsetKeys.plan(table, partition, sweep, index, unit.unit().planHash());
        Map<String, Object> value = offsets.offset(key);
        if (value == null) {
            throw new IdentityConflictException("a unit is committed without its plan " + key);
        }
        return OffsetCodec.decodePlan(key, value);
    }

    // The range units, in plan order, must run from an open start to an open end without a gap.
    private static boolean coversTheWholeKey(List<Plan> plans) {
        Optional<List<String>> reached = Optional.empty();
        boolean first = true;
        for (Plan plan : plans) {
            for (PlanUnit unit : plan.units()) {
                if (unit.extraPredicate().isPresent()) {
                    continue;
                }
                KeyRange range = unit.range();
                if (first ? range.lower().isPresent() : !range.lower().equals(reached)) {
                    return false;
                }
                first = false;
                if (range.upper().isEmpty()) {
                    return plan == plans.get(plans.size() - 1) && unit == lastRangeUnit(plan);
                }
                reached = range.upper();
            }
        }
        return false;
    }

    private static PlanUnit lastRangeUnit(Plan plan) {
        PlanUnit last = null;
        for (PlanUnit unit : plan.units()) {
            if (unit.extraPredicate().isEmpty()) {
                last = unit;
            }
        }
        return last;
    }
}
