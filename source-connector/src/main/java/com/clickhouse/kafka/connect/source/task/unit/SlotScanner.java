package com.clickhouse.kafka.connect.source.task.unit;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The slots' pending work, read from {@code system.parts} at most once per scan interval and shared
 * by the fresh-part and merged-away policies. Work already delivered in this task since the scan is
 * skipped, and so are the blocks claimed by units handed out: no two units read at once hold the
 * same block of a slot, even when a rescan finds a block read by name merged into a holding part.
 */
final class SlotScanner {

    private final SlotSources sources;
    private List<SlotWork> work = List.of();
    private List<Part> parts = List.of();
    private long scannedAt = Long.MIN_VALUE;
    // per partition and slot, the positions of the units handed out and not yet given back
    private final Map<String, IntervalSet> claimed = new HashMap<>();

    SlotScanner(SlotSources sources) {
        this.sources = sources;
    }

    /** The first pending work of the kind, its delivered and claimed blocks removed. */
    Optional<SlotWork> next(boolean fresh) {
        long now = sources.clock.getAsLong();
        if (scannedAt == Long.MIN_VALUE || now - scannedAt >= sources.scanIntervalMs) {
            parts = sources.activeParts.get();
            work =
                    SlotDiscovery.find(
                            sources.slots,
                            parts,
                            sources.closedSets,
                            (p, s) -> sources.book.progress(p, s));
            scannedAt = now;
        }
        for (SlotWork w : work) {
            if (w.fresh() != fresh) {
                continue;
            }
            // in position space: the delivered history is never expanded into blocks
            IntervalSet left =
                    Slots.toPositions(w.slot(), w.blocks())
                            .minus(sources.book.progress(w.partition(), w.slot()).positions())
                            .minus(claimed.getOrDefault(key(w), IntervalSet.empty()));
            if (!left.isEmpty()) {
                return Optional.of(
                        new SlotWork(
                                w.partSource(), w.slot(), capped(Slots.toBlocks(w.slot(), left))));
            }
        }
        return Optional.empty();
    }

    /** The work's blocks are being read: {@link #next} leaves them out until {@link #unclaim}. */
    void claim(SlotWork w) {
        claimed.merge(key(w), positions(w), IntervalSet::union);
    }

    void unclaim(SlotWork w) {
        IntervalSet left = claimed.getOrDefault(key(w), IntervalSet.empty()).minus(positions(w));
        if (left.isEmpty()) {
            claimed.remove(key(w));
        } else {
            claimed.put(key(w), left);
        }
    }

    private static String key(SlotWork w) {
        return w.partition() + "/" + w.slot();
    }

    private static IntervalSet positions(SlotWork w) {
        return Slots.toPositions(w.slot(), w.blocks());
    }

    /** The next {@link #next} reads {@code system.parts} again, whenever the last scan was. */
    void rescan() {
        scannedAt = Long.MIN_VALUE;
    }

    /**
     * The unit's blocks added to its slot's progress, with the fingerprint of a part as inserted it
     * read; refuses a closed-set block (I-03).
     */
    SlotProgress delivered(SlotWork w) {
        SlotProgress progress = sources.book.progress(w.partition(), w.slot());
        IntervalSet closed = sources.closedSets.apply(w.partition());
        for (long[] range : w.blocks().ranges()) {
            for (long block = range[0]; block <= range[1]; block++) {
                progress = progress.withBlock(block, closed);
            }
        }
        if (!sources.fingerprints) {
            return progress;
        }
        return w.partSource().isAsInserted()
                ? progress.withFingerprint(w.partSource(), parts)
                : progress.withFingerprints(parts);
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
        long lastKept = ranges.get(ReadUnit.MAX_CLOSED_SET_RANGES - 1)[1];
        return blocks.intersect(IntervalSet.range(ranges.get(0)[0], lastKept));
    }
}
