package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The slots' pending work, read from {@code system.parts} at most once per scan interval and shared
 * by the fresh-part and merged-away policies. Work already delivered in this task since the scan is
 * skipped.
 */
final class SlotScanner {

    private final SlotSources sources;
    private List<SlotWork> work = List.of();
    private long scannedAt = Long.MIN_VALUE;

    SlotScanner(SlotSources sources) {
        this.sources = sources;
    }

    /** The first pending work of the kind, its delivered blocks removed. */
    Optional<SlotWork> next(boolean fresh) {
        long now = sources.clock.getAsLong();
        if (scannedAt == Long.MIN_VALUE || now - scannedAt >= sources.scanIntervalMs) {
            work =
                    SlotDiscovery.find(
                            sources.slots,
                            sources.activeParts.get(),
                            sources.closedSets,
                            (p, s) -> sources.book.progress(p, s));
            scannedAt = now;
        }
        for (SlotWork w : work) {
            if (w.fresh() != fresh) {
                continue;
            }
            IntervalSet left =
                    w.blocks().minus(sources.book.progress(w.partition(), w.slot()).blocks());
            if (!left.isEmpty()) {
                return Optional.of(new SlotWork(w.partSource(), w.slot(), capped(left)));
            }
        }
        return Optional.empty();
    }

    /** The unit's blocks added to its slot's progress; refuses a closed-set block (I-03). */
    SlotProgress delivered(SlotWork w) {
        SlotProgress progress = sources.book.progress(w.partition(), w.slot());
        IntervalSet closed = sources.closedSets.apply(w.partition());
        for (long[] range : w.blocks().ranges()) {
            for (long block = range[0]; block <= range[1]; block++) {
                progress = progress.withBlock(block, closed);
            }
        }
        return progress;
    }

    long maxRows() {
        return sources.maxRows;
    }

    void promote(SlotProgress progress) {
        sources.book.promote(progress);
    }

    // a read names at most this many block ranges; the rest waits for the next unit
    private static IntervalSet capped(IntervalSet blocks) {
        List<long[]> ranges = blocks.ranges();
        if (ranges.size() <= ReadUnit.MAX_CLOSED_SET_RANGES) {
            return blocks;
        }
        List<long[]> first = new ArrayList<>(ranges.subList(0, ReadUnit.MAX_CLOSED_SET_RANGES));
        IntervalSet capped = IntervalSet.empty();
        for (long[] r : first) {
            capped = capped.union(IntervalSet.range(r[0], r[1]));
        }
        return capped;
    }
}
