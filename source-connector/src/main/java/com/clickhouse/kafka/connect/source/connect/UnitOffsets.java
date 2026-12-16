package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import java.util.Map;

/**
 * The source partition and offset each record of a tile carries. The first carries the plan entry,
 * the last the tile's done value, the others "partial"; a tile of one record carries its plan
 * inline. Every record has a real offset.
 */
final class UnitOffsets {

    private final Map<String, ?> unitKey;
    private final Map<String, ?> planKey;
    private final Map<String, ?> planValue;
    private final Map<String, ?> partial = OffsetCodec.partial();
    private final Map<String, ?> done;
    private final Map<String, ?> doneWithPlan;

    UnitOffsets(String table, Commit commit) {
        Plan plan = commit.plan();
        StoredPlan stored = StoredPlan.of(plan);
        UnitProgress progress = UnitProgress.done(stored.hash(), commit.rows());
        this.unitKey =
                OffsetKeys.unit(table, plan.partition(), plan.sweep(), plan.index(), commit.unit());
        this.planKey =
                OffsetKeys.plan(table, plan.partition(), plan.sweep(), plan.index(), stored.hash());
        this.planValue = OffsetCodec.encode(stored);
        this.done = OffsetCodec.encode(progress);
        this.doneWithPlan = OffsetCodec.encode(progress, stored);
    }

    Map<String, ?> partition(int record, int records) {
        return record == 0 && records > 1 ? planKey : unitKey;
    }

    Map<String, ?> offset(int record, int records) {
        if (records == 1) {
            return doneWithPlan;
        }
        if (record == 0) {
            return planValue;
        }
        return record == records - 1 ? done : partial;
    }
}
