package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The key slices of the huge blocks of the task's slots (hld-v4 §8.3, I-05), in plan order, block
 * after block. Each slice is read from the part holding its block when it is handed out, its fresh
 * part or the part a merge moved it to, so a merge mid-slices changes only where the rest are read.
 * Before a slice is read from a part as inserted, that part must be the one the slice plan was cut
 * from, or the block's number went to another insert; a part a merge or mutation wrote can't be
 * compared, so the slices found empty in another part are read again from it. The first slice
 * committed names the block in its slot entry as being sliced; the last adds it to the slot's
 * delivered set; the others commit only their own entry. Both slot entries keep the plan's
 * fingerprint, never the holding part's.
 */
final class SlicePolicy implements UnitPolicy {

    private final SlotScanner scanner;
    private final KeySlices slices;
    private final Map<WorkItem, SliceWork> items = new HashMap<>();
    private final Map<WorkItem, Commit> commits = new HashMap<>();

    SlicePolicy(SlotScanner scanner) {
        this.scanner = scanner;
        this.slices = scanner.slices();
    }

    @Override
    public UnitKind kind() {
        return UnitKind.KEY_SLICE;
    }

    @Override
    public Optional<WorkItem> next() {
        scanner.refresh();
        for (SlicedBlock block : slices.blocks()) {
            // not visible now (a moment between parts): it waits, it is never given up on
            Optional<Part> part = scanner.holdingPart(block.partition(), block.block());
            if (part.isEmpty()) {
                continue;
            }
            slices.requirePlannedPart(block, part.get());
            block.heldBy(part.get().name());
            boolean opened = opened(block);
            OptionalInt slice = block.handOut(opened);
            if (slice.isPresent()) {
                WorkItem item = new WorkItem(kind(), block.id() + "/" + slice.getAsInt());
                items.put(item, new SliceWork(block, slice.getAsInt(), part.get()));
                return Optional.of(item);
            }
            if (!opened && block.stuck()) {
                slices.readWhole(block);
            }
        }
        return Optional.empty();
    }

    // a slice of the block was sent with rows: its slot entry names the block
    private boolean opened(SlicedBlock block) {
        return scanner.progress(block.partition(), block.slot())
                .slicing()
                .containsKey(block.block());
    }

    @Override
    public ReadUnit readUnit(WorkItem item) {
        SliceWork w = work(item);
        PlanUnit slice = w.block.slice(w.slice);
        return ReadUnit.keySlice(
                w.block.partition(),
                w.part.name(),
                w.block.block(),
                Plan.keyColumns(w.block.plan()),
                slice.range(),
                slice.extraPredicate().orElse(null));
    }

    @Override
    public long expectedRows(WorkItem item) {
        SliceWork w = work(item);
        return w.block.slice(w.slice).estimatedRows();
    }

    // computed when the read is returned, on the slot's progress as delivered by then
    @Override
    public Commit commit(WorkItem item, int rows) {
        SliceWork w = work(item);
        SlicedBlock block = w.block;
        Commit commit;
        if (block.lastLeft(w.slice)) {
            commit =
                    Commit.slice(
                            block.plan(),
                            block.block(),
                            w.slice,
                            rows,
                            scanner.delivered(block),
                            false,
                            true);
        } else if (rows == 0 || opened(block)) {
            SlotProgress progress = scanner.progress(block.partition(), block.slot());
            commit =
                    Commit.slice(
                            block.plan(), block.block(), w.slice, rows, progress, false, false);
        } else {
            commit =
                    Commit.slice(
                            block.plan(),
                            block.block(),
                            w.slice,
                            rows,
                            scanner.slicing(block),
                            true,
                            false);
        }
        commits.put(item, commit);
        return commit;
    }

    @Override
    public void completed(WorkItem item) {
        Commit commit = commits.remove(item);
        if (commit == null) {
            throw new IllegalStateException(item + " completed without a commit");
        }
        SliceWork w = items.remove(item);
        scanner.promote(commit.slotProgress());
        if (commit.rows() == 0) {
            w.block.doneEmpty(w.slice, w.part.name());
        } else {
            w.block.done(w.slice);
        }
        if (w.block.complete()) {
            slices.finished(w.block);
        }
    }

    // the part went away (a merge, a drop): the slice is read from the part holding it now
    @Override
    public void abandon(WorkItem item) {
        release(item);
        scanner.rescan();
    }

    @Override
    public void release(WorkItem item) {
        commits.remove(item);
        SliceWork w = items.remove(item);
        if (w != null) {
            w.block.release(w.slice);
        }
    }

    // too short to open the block's slices in its slot entry: read again once another one has
    @Override
    public void postpone(WorkItem item) {
        commits.remove(item);
        SliceWork w = work(item);
        items.remove(item);
        w.block.postpone(w.slice);
    }

    private SliceWork work(WorkItem item) {
        SliceWork w = items.get(item);
        if (w == null) {
            throw new IllegalArgumentException(item + " isn't pending in this task");
        }
        return w;
    }

    private static final class SliceWork {
        final SlicedBlock block;
        final int slice;
        final Part part;

        SliceWork(SlicedBlock block, int slice, Part part) {
            this.block = block;
            this.slice = slice;
            this.part = Objects.requireNonNull(part);
        }
    }
}
