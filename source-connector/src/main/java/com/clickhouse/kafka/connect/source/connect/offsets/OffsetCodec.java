package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.PartialCommitException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.SliceProgress;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.model.StartSet;
import com.clickhouse.kafka.connect.source.model.StreamCursor;
import com.clickhouse.kafka.connect.source.model.UnitProgress;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Turns progress into Connect offset values and back. Every value carries a format version and a
 * status. Reading refuses a committed "partial" value, an unknown version or field, and a value
 * over the size cap: each stops the task instead of being read as a fresh start.
 */
public final class OffsetCodec {

    static final long VERSION = 1L;

    /** The largest value Connect may store for a key; above it the task stops. */
    public static final int MAX_VALUE_BYTES = 256 * 1024;

    private static final String DONE = "done";
    private static final String PARTIAL = "partial";
    private static final String CURSOR = "cursor";
    private static final String HASH_SEPARATOR = ",";

    private OffsetCodec() {}

    /** The value of every record of a unit except the first and the last. */
    public static Map<String, Object> partial() {
        return value(PARTIAL);
    }

    public static Map<String, Object> encode(StoredPlan plan) {
        Map<String, Object> value = value(DONE);
        value.put("pp", plan.json());
        return value;
    }

    /** Reads a plan key's value; the stored JSON must hash to the key's {@code ph}. */
    public static StoredPlan decodePlan(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("pp"), DONE);
        StoredPlan plan = parsePlan(key, string(key, value, "pp"));
        checkMatches(key, plan, string(key, key, "ph"));
        return plan;
    }

    /** The sweep entry: the hashes of a sweep's plans, in plan-index order. */
    public static Map<String, Object> encodeSweep(List<StoredPlan> plans) {
        StringJoiner hashes = new StringJoiner(HASH_SEPARATOR);
        plans.forEach(plan -> hashes.add(plan.hash()));
        Map<String, Object> value = value(DONE);
        value.put("phs", hashes.toString());
        return value;
    }

    /**
     * The plan hashes of a sweep entry, in plan-index order: at least one, at most {@link
     * Plan#MAX_PLANS_PER_SWEEP}, each a plan hash, none twice.
     */
    public static List<String> decodeSweep(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("phs"), DONE);
        List<String> hashes = List.of(string(key, value, "phs").split(HASH_SEPARATOR, -1));
        boolean wellFormed =
                hashes.size() <= Plan.MAX_PLANS_PER_SWEEP
                        && hashes.stream().allMatch(h -> PlanHash.FORMAT.matcher(h).matches())
                        && new HashSet<>(hashes).size() == hashes.size();
        if (!wellFormed) {
            throw new IdentityConflictException("sweep entry unreadable for " + key);
        }
        return hashes;
    }

    public static Map<String, Object> encode(UnitProgress unit) {
        Map<String, Object> value = value(DONE);
        value.put("ph", unit.planHash());
        value.put("rows", unit.rows());
        return value;
    }

    /** A unit of a single record also carries its plan: one record can carry one offset. */
    public static Map<String, Object> encode(UnitProgress unit, StoredPlan inlinePlan) {
        if (!unit.planHash().equals(inlinePlan.hash())) {
            throw new IllegalArgumentException(unit + " isn't a unit of " + inlinePlan);
        }
        Map<String, Object> value = encode(unit);
        value.put("pp", inlinePlan.json());
        return value;
    }

    /** A unit's progress and the plan it carries, checked against the unit's hash and key. */
    public static DecodedUnit decodeUnit(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("ph", "rows", "pp"), DONE);
        UnitProgress unit =
                readable(
                        key,
                        "unit progress",
                        () ->
                                UnitProgress.done(
                                        string(key, value, "ph"), number(key, value, "rows")));
        StoredPlan plan = value.containsKey("pp") ? parsePlan(key, string(key, value, "pp")) : null;
        if (plan != null) {
            checkMatches(key, plan, unit.planHash());
        }
        return new DecodedUnit(unit, plan);
    }

    public static Map<String, Object> encode(StreamCursor cursor) {
        Map<String, Object> value = value(cursor.isDone() ? DONE : CURSOR);
        value.put("c", cursor.position());
        value.put("ph", cursor.planHash());
        return value;
    }

    public static StreamCursor decodeStream(Map<String, ?> key, Map<String, ?> value) {
        String status = checked(key, value, Set.of("c", "ph"), CURSOR, DONE);
        String planHash = string(key, value, "ph");
        String position = string(key, value, "c");
        return readable(
                key,
                "stream cursor",
                () ->
                        status.equals(DONE)
                                ? StreamCursor.done(planHash, position)
                                : StreamCursor.at(planHash, position));
    }

    /**
     * A slot's value; {@code ks} only while blocks are being sliced, so other values don't change.
     */
    public static Map<String, Object> encode(SlotProgress slot) {
        Map<String, Object> value = value(DONE);
        value.put("dl", slot.positions().toString());
        value.put("fp", PlanJson.writeStrings(slot.fingerprints()));
        if (!slot.slicing().isEmpty()) {
            Map<String, String> slicing = new TreeMap<>();
            slot.slicing().forEach((block, hash) -> slicing.put(Long.toString(block), hash));
            value.put("ks", PlanJson.writeStrings(slicing));
        }
        return value;
    }

    /**
     * The partition and slot come from the key. A block being sliced must be one of the slot's, not
     * delivered, with a well-formed slice plan hash.
     */
    public static SlotProgress decodeSlot(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("dl", "fp", "ks"), DONE);
        Map<Long, String> slicing = new TreeMap<>();
        if (value.containsKey("ks")) {
            readable(
                            key,
                            "blocks being sliced",
                            () -> PlanJson.readStrings(string(key, value, "ks")))
                    .forEach(
                            (block, hash) -> {
                                if (!PlanHash.FORMAT.matcher(hash).matches()) {
                                    throw new IdentityConflictException(
                                            "slice plan hash " + hash + " unreadable for " + key);
                                }
                                slicing.put(
                                        readable(key, "sliced block", () -> Long.parseLong(block)),
                                        hash);
                            });
        }
        return readable(
                key,
                "slot progress",
                () ->
                        SlotProgress.of(
                                string(key, key, "p"),
                                Math.toIntExact(number(key, key, "slot")),
                                IntervalSet.parse(string(key, value, "dl")),
                                PlanJson.readStrings(string(key, value, "fp")),
                                slicing));
    }

    public static Map<String, Object> encode(SliceProgress slice) {
        Map<String, Object> value = value(DONE);
        value.put("sh", slice.slicePlanHash());
        value.put("rows", slice.rows());
        return value;
    }

    /** A slice of a single record also carries its slice plan: one record can carry one offset. */
    public static Map<String, Object> encode(SliceProgress slice, StoredPlan inlinePlan) {
        if (!slice.slicePlanHash().equals(inlinePlan.hash())) {
            throw new IllegalArgumentException(slice + " isn't a slice of " + inlinePlan);
        }
        Map<String, Object> value = encode(slice);
        value.put("sp", inlinePlan.json());
        return value;
    }

    /** A slice's progress and the slice plan it carries, checked against its hash and key. */
    public static DecodedSlice decodeSlice(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("sh", "rows", "sp"), DONE);
        SliceProgress slice =
                readable(
                        key,
                        "slice progress",
                        () ->
                                SliceProgress.done(
                                        string(key, value, "sh"), number(key, value, "rows")));
        StoredPlan plan = value.containsKey("sp") ? parsePlan(key, string(key, value, "sp")) : null;
        if (plan != null) {
            checkSlicePlan(key, plan, slice.slicePlanHash());
        }
        return new DecodedSlice(slice, plan);
    }

    /** The slice plan entry of a huge block. */
    public static Map<String, Object> encodeSlicePlan(StoredPlan slicePlan) {
        Map<String, Object> value = value(DONE);
        value.put("sp", slicePlan.json());
        return value;
    }

    /**
     * Reads a slice plan key's value: the stored JSON must hash to the key's {@code sh} and be a
     * slice plan of the key's block.
     */
    public static StoredPlan decodeSlicePlan(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("sp"), DONE);
        StoredPlan plan = parsePlan(key, string(key, value, "sp"));
        checkSlicePlan(key, plan, string(key, key, "sh"));
        return plan;
    }

    public static Map<String, Object> encode(StartSet start) {
        Map<String, String> json = new TreeMap<>();
        start.blocksByPartition()
                .forEach((partition, blocks) -> json.put(partition, blocks.toString()));
        Map<String, Object> value = value(DONE);
        value.put("ex", PlanJson.writeStrings(json));
        return value;
    }

    public static StartSet decodeStart(Map<String, ?> key, Map<String, ?> value) {
        checked(key, value, Set.of("ex"), DONE);
        return readable(
                key,
                "start set",
                () -> {
                    Map<String, IntervalSet> blocks = new TreeMap<>();
                    PlanJson.readStrings(string(key, value, "ex"))
                            .forEach(
                                    (partition, set) ->
                                            blocks.put(partition, IntervalSet.parse(set)));
                    return StartSet.of(blocks);
                });
    }

    /** The value's size once Connect writes it: UTF-8 JSON, with strings escaped. */
    /** The size a plan's entry would have, before {@link StoredPlan#of} refuses it. */
    public static long planEntryBytes(Plan plan) {
        Map<String, Object> value = value(DONE);
        value.put("pp", PlanJson.write(plan));
        return serializedBytes(value);
    }

    public static long serializedBytes(Map<String, ?> value) {
        return PlanJson.utf8Length(value);
    }

    private static Map<String, Object> value(String status) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("v", VERSION);
        value.put("s", status);
        return value;
    }

    /** Checks the common rules, the fields and the status; returns the status. */
    private static String checked(
            Map<String, ?> key, Map<String, ?> value, Set<String> fields, String... statuses) {
        if (PARTIAL.equals(value.get("s"))) {
            throw new PartialCommitException("committed partial offset for " + key);
        }
        Object version = value.get("v");
        boolean integer = version instanceof Long || version instanceof Integer;
        if (!integer || ((Number) version).longValue() != VERSION) {
            throw new IdentityConflictException("unknown offset format " + version + " for " + key);
        }
        for (String field : value.keySet()) {
            if (!field.equals("v") && !field.equals("s") && !fields.contains(field)) {
                throw new IdentityConflictException(
                        "unknown offset field " + field + " for " + key);
            }
        }
        if (serializedBytes(value) > MAX_VALUE_BYTES) {
            throw new IdentityConflictException(
                    "offset value over " + MAX_VALUE_BYTES + " bytes for " + key);
        }
        String status = string(key, value, "s");
        for (String allowed : statuses) {
            if (allowed.equals(status)) {
                return status;
            }
        }
        throw new IdentityConflictException("unexpected status " + status + " for " + key);
    }

    /** The plan must hash to {@code hash} and belong to the key's partition, sweep and index. */
    private static void checkMatches(Map<String, ?> key, StoredPlan stored, String hash) {
        boolean sameUnit =
                stored.plan().partition().equals(key.get("p"))
                        && stored.plan().sweep() == number(key, key, "sw")
                        && stored.plan().index() == number(key, key, "pi");
        if (!stored.hash().equals(hash) || !sameUnit) {
            throw new IdentityConflictException(
                    "stored " + stored + " doesn't match its key " + key);
        }
    }

    // a slice plan is one plan of tiles over the key's block alone, which belongs to the key's slot
    private static void checkSlicePlan(Map<String, ?> key, StoredPlan stored, String hash) {
        Plan plan = stored.plan();
        long block = number(key, key, "blk");
        boolean ofTheBlock =
                plan.partition().equals(key.get("p"))
                        && plan.sweep() == Plan.SNAPSHOT_SWEEP
                        && plan.index() == 0
                        && plan.closedSet().equals(IntervalSet.of(block))
                        && Slots.slotOf(block) == number(key, key, "slot")
                        && !plan.units().isEmpty()
                        && plan.units().stream().allMatch(u -> u.kind() == PlanUnit.Kind.TILE);
        if (!stored.hash().equals(hash) || !ofTheBlock) {
            throw new IdentityConflictException(
                    "stored slice plan " + stored + " doesn't match its key " + key);
        }
    }

    private static StoredPlan parsePlan(Map<String, ?> key, String json) {
        try {
            return StoredPlan.parse(json);
        } catch (IllegalArgumentException e) {
            throw unreadable(key, "plan", e);
        }
    }

    // The model refuses invalid values; read back from the offsets, they make the value unreadable.
    private static <T> T readable(Map<String, ?> key, String what, Supplier<T> decode) {
        try {
            return decode.get();
        } catch (IllegalArgumentException | ArithmeticException e) {
            throw unreadable(key, what, e);
        }
    }

    private static String string(Map<String, ?> key, Map<String, ?> value, String field) {
        Object v = value.get(field);
        if (!(v instanceof String)) {
            throw new IdentityConflictException(field + " isn't a string for " + key);
        }
        return (String) v;
    }

    /** Connect reads offsets back as Long; values built in memory may hold Integer. */
    private static long number(Map<String, ?> key, Map<String, ?> value, String field) {
        Object v = value.get(field);
        if (!(v instanceof Long) && !(v instanceof Integer)) {
            throw new IdentityConflictException(field + " isn't an integer for " + key);
        }
        return ((Number) v).longValue();
    }

    private static IdentityConflictException unreadable(
            Map<String, ?> key, String what, RuntimeException cause) {
        return new IdentityConflictException(what + " unreadable for " + key, cause);
    }

    /** A slice's progress and, for a slice of a single record, the slice plan it carries. */
    public static final class DecodedSlice {
        private final SliceProgress slice;
        private final StoredPlan inlinePlan;

        private DecodedSlice(SliceProgress slice, StoredPlan inlinePlan) {
            this.slice = slice;
            this.inlinePlan = inlinePlan;
        }

        public SliceProgress slice() {
            return slice;
        }

        public Optional<StoredPlan> inlinePlan() {
            return Optional.ofNullable(inlinePlan);
        }
    }

    /** A unit's progress and, for a unit of a single record, the plan it carries. */
    public static final class DecodedUnit {
        private final UnitProgress unit;
        private final StoredPlan inlinePlan;

        private DecodedUnit(UnitProgress unit, StoredPlan inlinePlan) {
            this.unit = unit;
            this.inlinePlan = inlinePlan;
        }

        public UnitProgress unit() {
            return unit;
        }

        public Optional<StoredPlan> inlinePlan() {
            return Optional.ofNullable(inlinePlan);
        }
    }
}
