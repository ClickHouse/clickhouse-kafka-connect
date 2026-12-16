package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.OffsetCodec;
import com.clickhouse.kafka.connect.source.connect.offsets.OffsetKeys;
import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The source partition and offset each record of a unit carries. A tile's first record carries the
 * plan entry, its last the tile's done value, the others "partial"; a tile of one record carries
 * its plan inline. A tile that carries its whole sweep starts with every plan entry of the sweep
 * and the sweep entry instead. A slot unit's records carry the slot key, "partial" and then the
 * slot's new value. Every record has a real offset.
 */
final class UnitOffsets {

    private final Map<String, ?> unitKey;
    private final List<Entry> lead = new ArrayList<>();
    private final Map<String, ?> partial = OffsetCodec.partial();
    private final Map<String, ?> done;
    private final Map<String, ?> doneAlone;
    private final int recordsNeeded;

    /**
     * @param carriedSweep every plan of the tile's sweep, by plan index, when its records must
     *     carry them all; empty otherwise
     */
    UnitOffsets(String table, Commit commit, List<Plan> carriedSweep) {
        switch (commit.kind()) {
            case TILE:
                Plan plan = commit.plan();
                StoredPlan stored = StoredPlan.of(plan);
                UnitProgress progress = UnitProgress.done(stored.hash(), commit.rows());
                this.unitKey =
                        OffsetKeys.unit(
                                table, plan.partition(), plan.sweep(), plan.index(), commit.unit());
                this.done = OffsetCodec.encode(progress);
                this.doneAlone = OffsetCodec.encode(progress, stored);
                if (carriedSweep.isEmpty()) {
                    lead.add(Entry.plan(table, stored));
                    this.recordsNeeded = 1;
                } else {
                    List<StoredPlan> sweep = new ArrayList<>();
                    for (Plan member : carriedSweep) {
                        StoredPlan entry = StoredPlan.of(member);
                        sweep.add(entry);
                        lead.add(Entry.plan(table, entry));
                    }
                    lead.add(
                            new Entry(
                                    OffsetKeys.sweep(table, plan.partition(), plan.sweep()),
                                    OffsetCodec.encodeSweep(sweep)));
                    this.recordsNeeded = lead.size() + 1;
                }
                break;
            case SLOT:
                SlotProgress slot = commit.slotProgress();
                this.unitKey = OffsetKeys.slot(table, slot.partition(), slot.slot());
                this.done = OffsetCodec.encode(slot);
                this.doneAlone = done;
                this.recordsNeeded = 1;
                break;
            default:
                throw new IllegalStateException("no offsets for a " + commit.kind() + " commit");
        }
    }

    /** The fewest records that can carry these offsets. */
    int recordsNeeded() {
        return recordsNeeded;
    }

    Map<String, ?> partition(int record, int records) {
        requireEnough(records);
        if (record == records - 1 || record >= lead.size()) {
            return unitKey;
        }
        return lead.get(record).key;
    }

    Map<String, ?> offset(int record, int records) {
        requireEnough(records);
        if (records == 1) {
            return doneAlone;
        }
        if (record == records - 1) {
            return done;
        }
        return record < lead.size() ? lead.get(record).value : partial;
    }

    private void requireEnough(int records) {
        if (records < recordsNeeded) {
            throw new IllegalStateException(
                    records + " records can't carry " + lead.size() + " entries and the unit's");
        }
    }

    private static final class Entry {
        final Map<String, ?> key;
        final Map<String, ?> value;

        Entry(Map<String, ?> key, Map<String, ?> value) {
            this.key = key;
            this.value = value;
        }

        static Entry plan(String table, StoredPlan stored) {
            Plan plan = stored.plan();
            return new Entry(
                    OffsetKeys.plan(
                            table, plan.partition(), plan.sweep(), plan.index(), stored.hash()),
                    OffsetCodec.encode(stored));
        }
    }
}
