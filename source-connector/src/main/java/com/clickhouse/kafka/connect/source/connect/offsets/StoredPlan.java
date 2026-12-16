package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.model.Plan;
import java.util.Objects;

/**
 * A plan as stored in the offsets: its canonical JSON, exactly as written, and the hash that names
 * it. A rewrite copies the stored JSON, never re-serializes the plan, so the hash never changes.
 */
public final class StoredPlan {

    private final Plan plan;
    private final String json;
    private final String hash;

    private StoredPlan(Plan plan, String json) {
        this.plan = plan;
        this.json = json;
        this.hash = PlanHash.of(json);
    }

    /**
     * @throws IllegalArgumentException if the plan's offset value would be over the size cap; the
     *     planner then splits the sweep into more plans
     */
    public static StoredPlan of(Plan plan) {
        StoredPlan stored = new StoredPlan(plan, PlanJson.write(plan));
        long bytes = OffsetCodec.serializedBytes(OffsetCodec.encode(stored));
        if (bytes > OffsetCodec.MAX_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    plan + " would be " + bytes + " bytes; at most " + OffsetCodec.MAX_VALUE_BYTES);
        }
        return stored;
    }

    /**
     * @throws IllegalArgumentException if the JSON isn't a valid plan
     */
    public static StoredPlan parse(String json) {
        return new StoredPlan(PlanJson.read(json), json);
    }

    public Plan plan() {
        return plan;
    }

    public String hash() {
        return hash;
    }

    /** The canonical JSON, exactly as stored and hashed. */
    public String json() {
        return json;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof StoredPlan && json.equals(((StoredPlan) o).json);
    }

    @Override
    public int hashCode() {
        return Objects.hash(json);
    }

    @Override
    public String toString() {
        return plan + " #" + hash;
    }
}
