package com.clickhouse.kafka.connect.source.model;

import java.util.regex.Pattern;

/**
 * What a part's name says: {@code <partition>_<min block>_<max block>_<level>[_<mutation>]}.
 * Partition ids never contain {@code _}, so the name splits unambiguously.
 */
public final class PartName {

    private static final Pattern NUMBER = Pattern.compile("0|[1-9]\\d*");

    private final String partition;
    private final long minBlock;
    private final long maxBlock;

    private PartName(String partition, long minBlock, long maxBlock) {
        this.partition = partition;
        this.minBlock = minBlock;
        this.maxBlock = maxBlock;
    }

    public static PartName parse(String name) {
        String[] fields = name.split("_", -1);
        boolean shape = (fields.length == 4 || fields.length == 5) && !fields[0].isEmpty();
        for (int i = 1; shape && i < fields.length; i++) {
            shape = NUMBER.matcher(fields[i]).matches();
        }
        if (!shape) {
            throw new IllegalArgumentException("not a part name: " + name);
        }
        long min = Long.parseLong(fields[1]);
        long max = Long.parseLong(fields[2]);
        if (max < min) {
            throw new IllegalArgumentException("part " + name + " has an inverted block range");
        }
        return new PartName(fields[0], min, max);
    }

    public String partition() {
        return partition;
    }

    public long minBlock() {
        return minBlock;
    }

    public long maxBlock() {
        return maxBlock;
    }

    public IntervalSet blocks() {
        return IntervalSet.range(minBlock, maxBlock);
    }

    @Override
    public String toString() {
        return partition + "_" + minBlock + "_" + maxBlock;
    }
}
