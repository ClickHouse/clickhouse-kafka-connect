package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.ReadResult;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.Optional;

/**
 * How one kind of data unit is found, read, proven complete and recorded. The poll loop uses only
 * this contract, so a new kind is a new policy. A policy keeps its own pending work, in memory: a
 * unit is taken off only when {@link #completed} says its batch was handed to Connect.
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

    /** The next unit to read, if any; the same one again until it's completed. */
    Optional<WorkItem> next();

    /** What to read: a tile, a part, or a holding part and its blocks. */
    ReadUnit readUnit(WorkItem item);

    /** What the unit's records commit, from a complete read. */
    Commit commit(WorkItem item, ReadResult result);

    /** The unit's batch was handed to Connect: don't read it again in this task's life. */
    void completed(WorkItem item);

    /**
     * The unit's read was incomplete and reading it again as it is can't help: a part read by name
     * went away. Nothing was delivered; the policy forgets the unit and finds its blocks again
     * where they are now. By default the unit stays pending as it is.
     */
    default void abandon(WorkItem item) {}

    /**
     * The unit was read but can't be committed yet; nothing was delivered. It is read again after
     * the policy's other pending units.
     *
     * @throws IllegalStateException if this kind's units are never held back
     */
    default void postpone(WorkItem item) {
        throw new IllegalStateException(kind() + " units are never postponed: " + item);
    }
}
