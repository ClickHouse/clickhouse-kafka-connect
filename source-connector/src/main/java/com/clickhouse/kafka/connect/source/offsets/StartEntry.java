package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The value of the table's start key in {@code incremental} mode: per partition, the blocks present
 * at the first start, which are never sent. A partition it doesn't list started empty. An empty map
 * is a recorded value too: the table was empty.
 */
public final class StartEntry {

    private static final Set<String> FIELDS = Set.of("ex");

    private final Map<String, IntervalSet> startSets;

    private StartEntry(Map<String, IntervalSet> startSets) {
        this.startSets = startSets;
    }

    public static StartEntry of(Map<String, IntervalSet> startSets) {
        return new StartEntry(Map.copyOf(startSets));
    }

    public static StartEntry from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        OffsetValues.status(key, value, OffsetValues.DONE);
        try {
            Map<String, IntervalSet> sets = new TreeMap<>();
            PlanJson.readStrings(OffsetValues.string(key, value, "ex"))
                    .forEach((partition, blocks) -> sets.put(partition, IntervalSet.parse(blocks)));
            return of(sets);
        } catch (IllegalArgumentException e) {
            throw OffsetValues.unreadable(key, "start set", e);
        }
    }

    public Map<String, IntervalSet> startSets() {
        return startSets;
    }

    /** The blocks of a partition never to send; empty for a partition the entry doesn't list. */
    public IntervalSet startSet(String partition) {
        return startSets.getOrDefault(partition, IntervalSet.empty());
    }

    public Map<String, Object> toOffset() {
        Map<String, String> json = new TreeMap<>();
        startSets.forEach((partition, blocks) -> json.put(partition, blocks.toString()));
        Map<String, Object> value = OffsetValues.value(OffsetValues.DONE);
        value.put("ex", PlanJson.writeStrings(json));
        return value;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof StartEntry && startSets.equals(((StartEntry) o).startSets);
    }

    @Override
    public int hashCode() {
        return startSets.hashCode();
    }

    @Override
    public String toString() {
        return "start sets " + startSets;
    }
}
