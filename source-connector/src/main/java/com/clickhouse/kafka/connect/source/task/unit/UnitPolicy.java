package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;

/**
 * How one kind of data unit is read, proven complete and recorded. The poll loop uses only this
 * contract, so a new kind is a new policy. Finding pending work and skipping what a restart already
 * delivered join it in phase 5, with the task state and the offsets they read.
 */
public interface UnitPolicy {

    UnitKind kind();

    /** Lower goes first; the kind's own by default. */
    default int priority() {
        return kind().priority();
    }

    default Coverage coverage() {
        return kind().coverage();
    }

    /** What to read: a tile, a part, or a holding part and its blocks. */
    ReadUnit readUnit(WorkItem item);

    /** The partition and offset the unit's last record commits, from a complete read. */
    Commit commit(WorkItem item, ReadResult result);
}
