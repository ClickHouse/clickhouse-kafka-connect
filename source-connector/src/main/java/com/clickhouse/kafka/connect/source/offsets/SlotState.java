package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * The value of a slot key: the slot's delivered blocks as positions (see {@link
 * com.clickhouse.kafka.connect.source.model.Slots}) and the fingerprints of the fresh parts it
 * read.
 */
public final class SlotState {

    private static final Set<String> FIELDS = Set.of("dl", "fp");

    private final IntervalSet deliveredPositions;
    private final Map<String, String> fingerprints;

    private SlotState(IntervalSet deliveredPositions, Map<String, String> fingerprints) {
        this.deliveredPositions = deliveredPositions;
        this.fingerprints = fingerprints;
    }

    public static SlotState of(IntervalSet deliveredPositions, Map<String, String> fingerprints) {
        return new SlotState(deliveredPositions, Map.copyOf(new TreeMap<>(fingerprints)));
    }

    public static SlotState from(Map<String, ?> key, Map<String, ?> value) {
        OffsetValues.checked(key, value, FIELDS);
        OffsetValues.status(key, value, OffsetValues.DONE);
        try {
            return of(
                    IntervalSet.parse(OffsetValues.string(key, value, "dl")),
                    PlanJson.readStrings(OffsetValues.string(key, value, "fp")));
        } catch (IllegalArgumentException e) {
            throw OffsetValues.unreadable(key, "slot state", e);
        }
    }

    public IntervalSet deliveredPositions() {
        return deliveredPositions;
    }

    public Map<String, String> fingerprints() {
        return fingerprints;
    }

    public Map<String, Object> toOffset() {
        Map<String, Object> value = OffsetValues.value(OffsetValues.DONE);
        value.put("dl", deliveredPositions.toString());
        value.put("fp", PlanJson.writeStrings(fingerprints));
        return value;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof SlotState)) {
            return false;
        }
        SlotState other = (SlotState) o;
        return deliveredPositions.equals(other.deliveredPositions)
                && fingerprints.equals(other.fingerprints);
    }

    @Override
    public int hashCode() {
        return Objects.hash(deliveredPositions, fingerprints);
    }

    @Override
    public String toString() {
        return "delivered " + deliveredPositions;
    }
}
