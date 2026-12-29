package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.ReadUnit;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * How one kind of data unit is found, read, proven complete and recorded. The poll loop uses only
 * this contract, so a new kind is a new policy. A policy keeps its own pending work, in memory: a
 * unit is taken off only when {@link #completed} says its batch was handed to Connect.
 *
 * <p>Several units may be read at once. A unit {@link #next} handed out stays out until it is
 * completed, abandoned, postponed or released, and is never handed out twice meanwhile. Every
 * method runs on the poll thread, except the supplier {@link #readUnits} returns.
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

    /** The next unit to read that isn't handed out already, if any; it is handed out now. */
    Optional<WorkItem> next();

    /** What to read: a tile, a part, or a holding part and its blocks. */
    ReadUnit readUnit(WorkItem item);

    /**
     * What to read at each attempt of a unit's read, from a reader thread: the supplier depends on
     * nothing {@link #next} or {@link #completed} change. By default the same unit every time.
     */
    default Supplier<ReadUnit> readUnits(WorkItem item) {
        ReadUnit unit = readUnit(item);
        return () -> unit;
    }

    /** The rows the unit is expected to hold, or 0 when that isn't known before it is read. */
    default long expectedRows(WorkItem item) {
        return 0;
    }

    /** What the unit's records commit, from a complete read of {@code rows} rows. */
    Commit commit(WorkItem item, int rows);

    /** The unit's batch was handed to Connect: don't read it again in this task's life. */
    void completed(WorkItem item);

    /**
     * The unit's read was incomplete and reading it again as it is can't help: a part read by name
     * went away. Nothing was delivered; the policy forgets the unit and finds its blocks again
     * where they are now. By default the unit stays pending as it is, to be handed out again.
     */
    default void abandon(WorkItem item) {
        release(item);
    }

    /**
     * The unit handed out wasn't delivered: its read was cancelled, or the poll failed. It is
     * pending again as it was before {@link #next} handed it out.
     */
    void release(WorkItem item);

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
