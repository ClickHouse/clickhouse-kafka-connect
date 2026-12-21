package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * A huge block read in key slices in this task: its frozen slice plan, the slices done (committed,
 * or read with no rows), those handed out, and those sent back because they were too short to open
 * the block's slices in its slot entry. Slices are handed out in plan order.
 *
 * <p>A slice read with no rows is done only while the part it was read from holds the block: once
 * another part does (a merge, a mutation, or a new insert under a reused number that a merge took
 * before any scan saw it), it is read again from that part. Nothing of it was sent, so reading it
 * again can't duplicate a row, and the rows of whatever insert holds the block now are all read.
 */
final class SlicedBlock {

    private final String partition;
    private final int slot;
    private final long block;
    private final Plan plan;
    private final String hash;
    private final BitSet done = new BitSet();
    private final BitSet out = new BitSet();
    private final BitSet postponed = new BitSet();
    // the slices done with no rows, by the part they were read from
    private final Map<Integer, String> emptyIn = new HashMap<>();

    /**
     * @param done the slices committed before this task started
     */
    SlicedBlock(String partition, int slot, long block, Plan plan, String hash, IntervalSet done) {
        this.partition = Objects.requireNonNull(partition);
        this.slot = slot;
        this.block = block;
        this.plan = Objects.requireNonNull(plan);
        this.hash = Objects.requireNonNull(hash);
        for (long[] range : done.ranges()) {
            this.done.set(Math.toIntExact(range[0]), Math.toIntExact(range[1]) + 1);
        }
    }

    String partition() {
        return partition;
    }

    int slot() {
        return slot;
    }

    long block() {
        return block;
    }

    Plan plan() {
        return plan;
    }

    String hash() {
        return hash;
    }

    PlanUnit slice(int number) {
        return plan.units().get(number);
    }

    /**
     * {@code part} holds the block now: the slices found empty in another part are to be read
     * again.
     */
    void heldBy(String part) {
        emptyIn.entrySet()
                .removeIf(
                        empty -> {
                            if (empty.getValue().equals(part)) {
                                return false;
                            }
                            done.clear(empty.getKey());
                            return true;
                        });
    }

    /**
     * The next slice to hand out: the first neither done, out nor sent back; once only slices sent
     * back are left, one of those if {@code opened} (another slice opened the block in its slot
     * entry, so a short one can commit now). It is out from now on.
     */
    OptionalInt handOut(boolean opened) {
        int next = firstFree(false);
        if (next < 0 && opened) {
            next = firstFree(true);
        }
        if (next < 0) {
            return OptionalInt.empty();
        }
        out.set(next);
        postponed.clear(next);
        return OptionalInt.of(next);
    }

    private int firstFree(boolean includePostponed) {
        for (int i = done.nextClearBit(0); i < plan.units().size(); i = done.nextClearBit(i + 1)) {
            if (!out.get(i) && (includePostponed || !postponed.get(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Whether nothing can open the block's slices any more: no slice out, and every slice left was
     * sent back as too short.
     */
    boolean stuck() {
        if (!out.isEmpty()) {
            return false;
        }
        for (int i = done.nextClearBit(0); i < plan.units().size(); i = done.nextClearBit(i + 1)) {
            if (!postponed.get(i)) {
                return false;
            }
        }
        return true;
    }

    /** Whether every slice but {@code number} is done: it is the block's last. */
    boolean lastLeft(int number) {
        int left = plan.units().size() - done.cardinality();
        return left == 1 && !done.get(number);
    }

    boolean complete() {
        return done.cardinality() == plan.units().size();
    }

    /** The slice is committed. */
    void done(int number) {
        done.set(number);
        out.clear(number);
        emptyIn.remove(number);
    }

    /** The slice was read from {@code part} and had no rows: nothing is committed for it. */
    void doneEmpty(int number, String part) {
        done(number);
        emptyIn.put(number, part);
    }

    void release(int number) {
        out.clear(number);
    }

    void postpone(int number) {
        out.clear(number);
        postponed.set(number);
    }

    /** {@code partition/slot/block}, also the key prefix of its slices' work items. */
    String id() {
        return id(partition, slot, block);
    }

    static String id(String partition, int slot, long block) {
        return partition + "/" + slot + "/" + block;
    }

    @Override
    public String toString() {
        return "block "
                + block
                + " of slot "
                + slot
                + " in "
                + partition
                + ", "
                + done.cardinality()
                + " of "
                + plan.units().size()
                + " slices done";
    }
}
