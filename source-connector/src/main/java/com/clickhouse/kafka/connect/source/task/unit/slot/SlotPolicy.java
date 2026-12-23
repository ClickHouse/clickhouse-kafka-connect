package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.task.unit.Commit;
import com.clickhouse.kafka.connect.source.task.unit.UnitKind;
import com.clickhouse.kafka.connect.source.task.unit.UnitPolicy;
import com.clickhouse.kafka.connect.source.task.unit.WorkItem;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * New blocks of the task's slots, of one kind: fresh parts read by name, or blocks a merge took
 * first, read from the part holding them. Both share one scan of {@code system.parts}.
 */
final class SlotPolicy implements UnitPolicy {

    private static final Logger LOG = LoggerFactory.getLogger(SlotPolicy.class);

    private final UnitKind kind;
    private final SlotScanner scanner;
    private final Map<WorkItem, SlotWork> items = new HashMap<>();
    private final Map<WorkItem, Commit> commits = new HashMap<>();

    SlotPolicy(UnitKind kind, SlotScanner scanner) {
        this.kind = kind;
        this.scanner = scanner;
    }

    @Override
    public UnitKind kind() {
        return kind;
    }

    @Override
    public Optional<WorkItem> next() {
        return scanner.next(kind == UnitKind.INCREMENTAL_FRESH)
                .map(
                        w -> {
                            WorkItem item = new WorkItem(kind, w.toString());
                            items.put(item, w);
                            scanner.claim(w);
                            return item;
                        });
    }

    @Override
    public ReadUnit readUnit(WorkItem item) {
        SlotWork w = work(item);
        if (w.fresh() && w.partRows() > scanner.maxRows()) {
            // it couldn't be cut into key slices: one transaction above W, held until commit
            LOG.warn(
                    "block {} of part {} has {} rows and can't be cut into key slices, so it is"
                            + " read in one transaction above max.rows.per.transaction",
                    w.blocks(),
                    w.part(),
                    w.partRows());
        }
        return w.fresh()
                ? ReadUnit.freshPart(w.partition(), w.part(), w.blocks().ranges().get(0)[0])
                : ReadUnit.mergedAway(w.partition(), w.part(), w.blocks());
    }

    @Override
    public long expectedRows(WorkItem item) {
        SlotWork w = work(item);
        return w.fresh() ? w.partRows() : 0;
    }

    // computed when the read is returned, on the slot's progress as delivered by then
    @Override
    public Commit commit(WorkItem item, int rows) {
        Commit commit = Commit.slot(scanner.delivered(work(item)));
        commits.put(item, commit);
        return commit;
    }

    @Override
    public void completed(WorkItem item) {
        Commit commit = commits.remove(item);
        if (commit == null) {
            throw new IllegalStateException(item + " completed without a commit");
        }
        scanner.promote(commit.slotProgress());
        scanner.unclaim(items.remove(item));
    }

    // the part went away (a merge, a drop): its blocks are found again in the parts there now
    @Override
    public void abandon(WorkItem item) {
        release(item);
        scanner.rescan();
    }

    @Override
    public void release(WorkItem item) {
        commits.remove(item);
        SlotWork w = items.remove(item);
        if (w != null) {
            scanner.unclaim(w);
        }
    }

    private SlotWork work(WorkItem item) {
        SlotWork w = items.get(item);
        if (w == null) {
            throw new IllegalArgumentException(item + " isn't pending in this task");
        }
        return w;
    }
}
