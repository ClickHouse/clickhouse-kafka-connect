package com.clickhouse.kafka.connect.source.connect.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Writes a plan as canonical JSON (keys sorted, no whitespace), so the same plan always gives the
 * same bytes and the same hash, and reads it back strictly.
 */
final class PlanJson {

    private static final ObjectMapper MAPPER =
            JsonMapper.builder()
                    .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                    .enable(DeserializationFeature.USE_LONG_FOR_INTS)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .build();

    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};

    private static final Set<String> PLAN_FIELDS = Set.of("p", "sw", "pi", "cs", "kc", "u", "fp");
    private static final Set<String> UNIT_FIELDS = Set.of("i", "k", "r", "x", "n");

    private PlanJson() {}

    static String write(Plan plan) {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("p", plan.partition());
        json.put("sw", plan.sweep());
        json.put("pi", plan.index());
        json.put("cs", plan.closedSet().toString());
        json.put("kc", plan.keyColumns());
        List<Map<String, Object>> units = new ArrayList<>();
        for (PlanUnit unit : plan.units()) {
            Map<String, Object> u = new LinkedHashMap<>();
            u.put("i", unit.index());
            u.put("k", kindCode(unit.kind()));
            u.put("r", unit.range().toJson());
            unit.extraPredicate().ifPresent(x -> u.put("x", x));
            u.put("n", unit.estimatedRows());
            units.add(u);
        }
        json.put("u", units);
        json.put("fp", plan.partFingerprints());
        try {
            return MAPPER.writeValueAsString(json);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("plan can't be written as JSON", e);
        }
    }

    static Plan read(String text) {
        Map<String, Object> json;
        json = object(text, "plan");
        checkFields(json, PLAN_FIELDS, "plan");
        List<PlanUnit> units = new ArrayList<>();
        for (Object item : list(json, "u")) {
            Map<String, Object> u = map(item, "unit");
            checkFields(u, UNIT_FIELDS, "plan unit");
            String kind = string(u, "k");
            if (!kind.equals("T") && !kind.equals("S")) {
                throw new IllegalArgumentException("unknown unit kind " + kind);
            }
            int index = smallInt(u, "i");
            KeyRange range = KeyRange.fromJson(map(u.get("r"), "key range"));
            long rows = number(u, "n");
            if (kind.equals("S")) {
                if (u.containsKey("x")) {
                    throw new IllegalArgumentException("a stream unit has no extra predicate");
                }
                units.add(PlanUnit.stream(index, range, rows));
            } else if (u.containsKey("x")) {
                units.add(PlanUnit.tile(index, range, string(u, "x"), rows));
            } else {
                units.add(PlanUnit.tile(index, range, rows));
            }
        }
        List<List<String>> keyColumns = new ArrayList<>();
        for (Object column : list(json, "kc")) {
            keyColumns.add(strings(column));
        }
        Map<String, String> fingerprints = new LinkedHashMap<>();
        map(json.get("fp"), "fingerprints")
                .forEach((part, hash) -> fingerprints.put(part, text(hash, part)));
        return Plan.of(
                string(json, "p"),
                smallInt(json, "sw"),
                smallInt(json, "pi"),
                IntervalSet.parse(string(json, "cs")),
                keyColumns,
                units,
                fingerprints);
    }

    /** A flat map of strings, e.g. part fingerprints, as canonical JSON. */
    static String writeStrings(Map<String, String> map) {
        try {
            return MAPPER.writeValueAsString(map);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("map can't be written as JSON", e);
        }
    }

    static Map<String, String> readStrings(String text) {
        Map<String, String> strings = new LinkedHashMap<>();
        object(text, "map of strings").forEach((k, v) -> strings.put(k, text(v, k)));
        return strings;
    }

    /** The UTF-8 length of a value written as JSON, the way Connect stores offsets. */
    static int utf8Length(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value).length;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("value can't be written as JSON", e);
        }
    }

    private static Map<String, Object> object(String text, String what) {
        Map<String, Object> json;
        try {
            json = MAPPER.readValue(text, OBJECT);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(what + " isn't valid JSON", e);
        }
        if (json == null) {
            throw new IllegalArgumentException(what + " is null");
        }
        return json;
    }

    private static void checkFields(Map<String, Object> json, Set<String> known, String what) {
        for (String field : json.keySet()) {
            if (!known.contains(field)) {
                throw new IllegalArgumentException("unknown " + what + " field " + field);
            }
        }
    }

    @SuppressWarnings("unchecked") // JSON objects are read as Map<String, Object>
    private static Map<String, Object> map(Object value, String what) {
        if (!(value instanceof Map)) {
            throw new IllegalArgumentException(what + " isn't a JSON object");
        }
        return (Map<String, Object>) value;
    }

    private static List<?> list(Map<String, Object> json, String field) {
        Object value = json.get(field);
        if (!(value instanceof List)) {
            throw new IllegalArgumentException(field + " isn't a JSON array");
        }
        return (List<?>) value;
    }

    private static List<String> strings(Object value) {
        if (!(value instanceof List)) {
            throw new IllegalArgumentException("not a JSON array of strings: " + value);
        }
        List<String> strings = new ArrayList<>();
        for (Object item : (List<?>) value) {
            strings.add(text(item, "array item"));
        }
        return strings;
    }

    private static String kindCode(PlanUnit.Kind kind) {
        switch (kind) {
            case TILE:
                return "T";
            case STREAM:
                return "S";
            default:
                throw new IllegalArgumentException("unit kind " + kind + " has no stored code");
        }
    }

    private static String text(Object value, String what) {
        if (!(value instanceof String)) {
            throw new IllegalArgumentException(what + " isn't a string");
        }
        return (String) value;
    }

    private static int smallInt(Map<String, Object> json, String field) {
        long value = number(json, field);
        if (value < 0 || value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(field + " out of range: " + value);
        }
        return (int) value;
    }

    private static String string(Map<String, Object> json, String field) {
        return text(json.get(field), field);
    }

    private static long number(Map<String, Object> json, String field) {
        Object value = json.get(field);
        if (!(value instanceof Long)) {
            throw new IllegalArgumentException(field + " isn't an integer");
        }
        return (Long) value;
    }
}
