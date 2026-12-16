package com.clickhouse.kafka.connect.source.model;

import java.util.Optional;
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
    private final long level;
    private final boolean mutated;

    private PartName(String partition, long minBlock, long maxBlock, long level, boolean mutated) {
        this.partition = partition;
        this.minBlock = minBlock;
        this.maxBlock = maxBlock;
        this.level = level;
        this.mutated = mutated;
    }

    public static PartName parse(String name) {
        Optional<String> problem = problem(name);
        if (problem.isPresent()) {
            throw new IllegalArgumentException(problem.get());
        }
        String[] fields = name.split("_", -1);
        return new PartName(
                fields[0],
                Long.parseLong(fields[1]),
                Long.parseLong(fields[2]),
                Long.parseLong(fields[3]),
                fields.length == 5);
    }

    /** Why {@code name} isn't a part name, or empty if it is. */
    public static Optional<String> problem(String name) {
        String[] fields = name.split("_", -1);
        boolean shape = (fields.length == 4 || fields.length == 5) && !fields[0].isEmpty();
        for (int i = 1; shape && i < fields.length; i++) {
            shape = NUMBER.matcher(fields[i]).matches();
        }
        if (!shape) {
            return Optional.of("not a part name: " + name);
        }
        try {
            if (Long.parseLong(fields[2]) < Long.parseLong(fields[1])) {
                return Optional.of("part " + name + " has an inverted block range");
            }
        } catch (NumberFormatException e) {
            return Optional.of("not a part name: " + name);
        }
        return Optional.empty();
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

    /** 0 for a part as inserted; each merge raises it. */
    public long level() {
        return level;
    }

    /** Whether a mutation rewrote the part: its name carries a mutation version. */
    public boolean isMutated() {
        return mutated;
    }

    public IntervalSet blocks() {
        return IntervalSet.range(minBlock, maxBlock);
    }

    @Override
    public String toString() {
        return partition + "_" + minBlock + "_" + maxBlock;
    }
}
