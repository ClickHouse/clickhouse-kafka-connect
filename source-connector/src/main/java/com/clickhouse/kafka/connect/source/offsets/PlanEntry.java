package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.guard.StopException;
import com.clickhouse.kafka.connect.source.guard.StopReason;
import java.util.Map;
import java.util.Set;

/** The value of a plan key: the plan's canonical JSON, whose hash names the key. */
public final class PlanEntry {

    private static final Set<String> FIELDS = Set.of("pp");

    private final String json;
    private final String hash;
    private final Plan plan;

    private PlanEntry(String json, Plan plan) {
        this.json = json;
        this.hash = PlanHash.of(json);
        this.plan = plan;
    }

    /**
     * @throws IllegalArgumentException if the entry would be over the offset size cap; the planner
     *     then splits the sweep into more plans
     */
    public static PlanEntry of(Plan plan) {
        PlanEntry entry = new PlanEntry(PlanJson.write(plan), plan);
        long bytes = OffsetValues.serializedBytes(entry.toOffset());
        if (bytes > OffsetValues.MAX_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    plan
                            + " would be "
                            + bytes
                            + " bytes; at most "
                            + OffsetValues.MAX_VALUE_BYTES);
        }
        return entry;
    }

    /** Reads the value of a plan key; the stored JSON must hash to the key's {@code ph}. */
    public static PlanEntry from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        OffsetValues.status(key, value, OffsetValues.DONE);
        PlanEntry entry = parse(key, OffsetValues.string(key, value, "pp"));
        entry.checkMatches(key, OffsetValues.string(key, key, "ph"));
        return entry;
    }

    /** The plan must hash to {@code hash} and belong to the key's partition, sweep and index. */
    void checkMatches(Map<String, ?> key, String hash) {
        boolean sameUnit =
                plan.partition().equals(key.get("p"))
                        && plan.sweep() == OffsetValues.number(key, key, "sw")
                        && plan.index() == OffsetValues.number(key, key, "pi");
        if (!this.hash.equals(hash) || !sameUnit) {
            throw new StopException(
                    StopReason.IDENTITY, "stored " + plan + " doesn't match its key " + key);
        }
    }

    static PlanEntry parse(Map<String, ?> key, String json) {
        try {
            return new PlanEntry(json, PlanJson.read(json));
        } catch (IllegalArgumentException e) {
            throw OffsetValues.unreadable(key, "plan", e);
        }
    }

    public String hash() {
        return hash;
    }

    public Plan plan() {
        return plan;
    }

    String json() {
        return json;
    }

    public Map<String, Object> toOffset() {
        Map<String, Object> value = OffsetValues.value(OffsetValues.DONE);
        value.put("pp", json);
        return value;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PlanEntry && json.equals(((PlanEntry) o).json);
    }

    @Override
    public int hashCode() {
        return json.hashCode();
    }

    @Override
    public String toString() {
        return plan + " #" + hash;
    }
}
