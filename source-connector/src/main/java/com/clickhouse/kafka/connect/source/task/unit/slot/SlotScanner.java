package com.clickhouse.kafka.connect.source.task.unit.slot;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.PartName;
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
    private final KeySlices slices;
    private List<SlotWork> work = List.of();
    private List<Part> parts = List.of();
    private long scannedAt = Long.MIN_VALUE;
    // per partition and slot, the positions of the units handed out and not yet given back
    private final Map<String, IntervalSet> claimed = new HashMap<>();

    SlotScanner(SlotSources sources) {
        this.sources = sources;
        this.slices = new KeySlices(sources.slices, sources.maxRows);
    }

    /**
     * Reads {@code system.parts} again if the last scan is older than the scan interval; the huge
     * blocks found are left to their key slices.
     */
    void refresh() {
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
            slices.register(work, sources.book::progress);
        }
    }

    /**
     * The first pending work of the kind, its delivered and claimed blocks and the blocks read in
     * key slices removed.
     */
    Optional<SlotWork> next(boolean fresh) {
        refresh();
        for (SlotWork w : work) {
            if (w.fresh() != fresh) {
                continue;
            }
            // in position space: the delivered history is never expanded into blocks
            IntervalSet left =
                    Slots.toPositions(w.slot(), w.blocks())
                            .minus(sources.book.progress(w.partition(), w.slot()).positions())
                            .minus(claimed.getOrDefault(key(w), IntervalSet.empty()))
                            .minus(slices.positions(w.partition(), w.slot()));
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
        return withFingerprints(progress, w.partSource());
    }

    /**
     * The last slice of a huge block is committed: the block added to its slot, with the
     * fingerprint its slice plan was cut from.
     */
    SlotProgress delivered(SlicedBlock block) {
        SlotProgress progress =
                sources.book
                        .progress(block.partition(), block.slot())
                        .withBlock(block.block(), sources.closedSets.apply(block.partition()));
        return withPlanFingerprint(progress, block);
    }

    /**
     * The first slice of a huge block is committed: the block is the slot's from now on, with the
     * fingerprint its slice plan was cut from, whatever part holds the block now, so a reused block
     * number stops the task before the rest of the slices.
     */
    SlotProgress slicing(SlicedBlock block) {
        SlotProgress progress =
                sources.book
                        .progress(block.partition(), block.slot())
                        .withSlicing(
                                block.block(),
                                block.hash(),
                                sources.closedSets.apply(block.partition()));
        return withPlanFingerprint(progress, block);
    }

    // the part as inserted the slices were planned on, never the part read at commit: a slice
    // plan's fingerprint is the only one every slice was checked against
    private SlotProgress withPlanFingerprint(SlotProgress progress, SlicedBlock block) {
        if (!sources.fingerprints) {
            return progress;
        }
        Map<String, String> asInserted = new HashMap<>();
        block.plan()
                .partFingerprints()
                .forEach(
                        (part, hash) -> {
                            if (!PartName.parse(part).isMutated()) {
                                asInserted.put(part, hash);
                            }
                        });
        return progress.withPartFingerprints(asInserted, parts);
    }

    SlotProgress progress(String partition, int slot) {
        return sources.book.progress(partition, slot);
    }

    // with the fingerprint of a part as inserted it read, where block numbers can be reused
    private SlotProgress withFingerprints(SlotProgress progress, Part read) {
        if (!sources.fingerprints) {
            return progress;
        }
        return read.isAsInserted()
                ? progress.withFingerprint(read, parts)
                : progress.withFingerprints(parts);
    }

    KeySlices slices() {
        return slices;
    }

    /** The active part of the last scan holding {@code block} of {@code partition}, if any. */
    Optional<Part> holdingPart(String partition, long block) {
        for (Part part : parts) {
            if (part.partitionId().equals(partition)
                    && part.minBlock() <= block
                    && block <= part.maxBlock()) {
                return Optional.of(part);
            }
        }
        return Optional.empty();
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
