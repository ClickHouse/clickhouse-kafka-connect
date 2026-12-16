package com.clickhouse.kafka.connect.source.model;

import java.util.Objects;

/** An active data part: its partition, the block range it holds and its row count. */
public final class Part {

    private final String name;
    private final String partitionId;
    private final long minBlock;
    private final long maxBlock;
    private final long level;
    private final long rows;
    private final String hashOfAllFiles;

    public Part(
            String name,
            String partitionId,
            long minBlock,
            long maxBlock,
            long level,
            long rows,
            String hashOfAllFiles) {
        this.name = Objects.requireNonNull(name);
        this.partitionId = Objects.requireNonNull(partitionId);
        this.minBlock = minBlock;
        this.maxBlock = maxBlock;
        this.level = level;
        this.rows = rows;
        this.hashOfAllFiles = Objects.requireNonNull(hashOfAllFiles);
    }

    public String name() {
        return name;
    }

    public String partitionId() {
        return partitionId;
    }

    public long minBlock() {
        return minBlock;
    }

    public long maxBlock() {
        return maxBlock;
    }

    public long level() {
        return level;
    }

    public long rows() {
        return rows;
    }

    /** Identifies the part's content; a reused block number shows up as a different hash. */
    public String hashOfAllFiles() {
        return hashOfAllFiles;
    }

    /** A part straight from one insert: never merged, one block. */
    public boolean isFresh() {
        return level == 0 && minBlock == maxBlock;
    }

    /** Fresh and never mutated: the part exactly as its insert wrote it. */
    public boolean isAsInserted() {
        return isFresh() && !PartName.parse(name).isMutated();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Part
                && name.equals(((Part) o).name)
                && hashOfAllFiles.equals(((Part) o).hashOfAllFiles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, hashOfAllFiles);
    }

    @Override
    public String toString() {
        return name;
    }
}
