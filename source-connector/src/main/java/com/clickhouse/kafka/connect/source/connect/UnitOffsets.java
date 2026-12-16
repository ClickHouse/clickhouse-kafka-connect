package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import java.util.Map;

/**
 * The source partition and offset each record of a unit carries. A tile's first record carries the
 * plan entry, its last the tile's done value, the others "partial"; a tile of one record carries
 * its plan inline. A slot unit's records carry the slot key, "partial" and then the slot's new
 * value. Every record has a real offset.
 */
final class UnitOffsets {

    private final Map<String, ?> unitKey;
    private final Map<String, ?> planKey;
    private final Map<String, ?> planValue;
    private final Map<String, ?> partial = OffsetCodec.partial();
    private final Map<String, ?> done;
    private final Map<String, ?> doneAlone;

    UnitOffsets(String table, Commit commit) {
        switch (commit.kind()) {
            case TILE:
                Plan plan = commit.plan();
                StoredPlan stored = StoredPlan.of(plan);
                UnitProgress progress = UnitProgress.done(stored.hash(), commit.rows());
                this.unitKey =
                        OffsetKeys.unit(
                                table, plan.partition(), plan.sweep(), plan.index(), commit.unit());
                this.planKey =
                        OffsetKeys.plan(
                                table, plan.partition(), plan.sweep(), plan.index(), stored.hash());
                this.planValue = OffsetCodec.encode(stored);
                this.done = OffsetCodec.encode(progress);
                this.doneAlone = OffsetCodec.encode(progress, stored);
                break;
            case SLOT:
                SlotProgress slot = commit.slotProgress();
                this.unitKey = OffsetKeys.slot(table, slot.partition(), slot.slot());
                this.planKey = null;
                this.planValue = null;
                this.done = OffsetCodec.encode(slot);
                this.doneAlone = done;
                break;
            default:
                throw new IllegalStateException("no offsets for a " + commit.kind() + " commit");
        }
    }

    Map<String, ?> partition(int record, int records) {
        return record == 0 && records > 1 && planKey != null ? planKey : unitKey;
    }

    Map<String, ?> offset(int record, int records) {
        if (records == 1) {
            return doneAlone;
        }
        if (record == records - 1) {
            return done;
        }
        return record == 0 && planValue != null ? planValue : partial;
    }
}
