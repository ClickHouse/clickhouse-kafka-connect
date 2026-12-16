package com.clickhouse.kafka.connect.source.metrics;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Where one task is: its snapshot tiles done, each partition's undelivered blocks with the age of
 * the oldest, and whether its config is stale. Written by the task, read by JMX from other threads.
 */
public final class ProgressView {

    private static final int PERCENT = 100;

    private final LongSupplier clock;
    private final AtomicLong tilesAssigned = new AtomicLong();
    private final AtomicLong tilesDone = new AtomicLong();
    private final Map<String, Backlog> backlogs = new ConcurrentHashMap<>();
    private volatile String staleReason;

    /**
     * @param clock milliseconds, for the age of the oldest undelivered block
     */
    public ProgressView(LongSupplier clock) {
        this.clock = clock;
    }

    void tiles(long assigned, long done) {
        tilesAssigned.set(assigned);
        tilesDone.set(done);
    }

    void tileDone() {
        tilesDone.incrementAndGet();
    }

    // The age counts from when this task first saw the block undelivered: parts carry no insert
    // time the connector reads, so a block already waiting at task start shows a younger age.
    void backlog(String partition, long undeliveredBlocks, long oldestUndeliveredBlock) {
        long now = clock.getAsLong();
        backlogs.compute(
                partition,
                (p, previous) -> {
                    boolean sameOldest =
                            previous != null
                                    && undeliveredBlocks > 0
                                    && previous.oldestUndeliveredBlock == oldestUndeliveredBlock;
                    long since = sameOldest ? previous.oldestSeenAtMs : now;
                    return new Backlog(undeliveredBlocks, oldestUndeliveredBlock, since);
                });
    }

    void stale(String why) {
        staleReason = why;
    }

    public long tilesAssigned() {
        return tilesAssigned.get();
    }

    public long tilesDone() {
        return tilesDone.get();
    }

    /** The share of this task's tiles committed; a task without tiles is done. */
    public long snapshotPercentDone() {
        long assigned = tilesAssigned.get();
        return assigned == 0 ? PERCENT : tilesDone.get() * PERCENT / assigned;
    }

    public Set<String> partitions() {
        return Set.copyOf(backlogs.keySet());
    }

    public Optional<Backlog> backlog(String partition) {
        return Optional.ofNullable(backlogs.get(partition));
    }

    /** How long the oldest undelivered block of the partition has waited; 0 when none waits. */
    public long oldestUndeliveredAgeMs(String partition) {
        Backlog backlog = backlogs.get(partition);
        if (backlog == null || backlog.undeliveredBlocks == 0) {
            return 0;
        }
        return Math.max(0, clock.getAsLong() - backlog.oldestSeenAtMs);
    }

    public boolean isStale() {
        return staleReason != null;
    }

    /** Why the config is stale; empty when it isn't. */
    public String staleReason() {
        String why = staleReason;
        return why == null ? "" : why;
    }

    /** A partition's undelivered blocks in this task's slots, as of the last scan. */
    public static final class Backlog {
        private final long undeliveredBlocks;
        private final long oldestUndeliveredBlock;
        private final long oldestSeenAtMs;

        private Backlog(long undeliveredBlocks, long oldestUndeliveredBlock, long oldestSeenAtMs) {
            this.undeliveredBlocks = undeliveredBlocks;
            this.oldestUndeliveredBlock = oldestUndeliveredBlock;
            this.oldestSeenAtMs = oldestSeenAtMs;
        }

        public long undeliveredBlocks() {
            return undeliveredBlocks;
        }

        /** The lowest undelivered block; {@code -1} when none is undelivered. */
        public long oldestUndeliveredBlock() {
            return oldestUndeliveredBlock;
        }
    }
}
