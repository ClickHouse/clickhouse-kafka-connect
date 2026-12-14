package com.clickhouse.kafka.connect.source.offsets;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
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
        for (Plan.Unit unit : plan.units()) {
            Map<String, Object> u = new LinkedHashMap<>();
            u.put("i", unit.index());
            u.put("k", unit.kind() == Plan.Unit.Kind.TILE ? "T" : "S");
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
        try {
            json = MAPPER.readValue(text, OBJECT);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("plan isn't valid JSON", e);
        }
        checkFields(json, PLAN_FIELDS, "plan");
        List<Plan.Unit> units = new ArrayList<>();
        for (Object item : list(json, "u")) {
            Map<String, Object> u = map(item, "unit");
            checkFields(u, UNIT_FIELDS, "plan unit");
            String kind = string(u, "k");
            if (!kind.equals("T") && !kind.equals("S")) {
                throw new IllegalArgumentException("unknown unit kind " + kind);
            }
            units.add(
                    Plan.Unit.of(
                            Math.toIntExact(number(u, "i")),
                            kind.equals("T") ? Plan.Unit.Kind.TILE : Plan.Unit.Kind.STREAM,
                            KeyRange.fromJson(map(u.get("r"), "key range")),
                            u.containsKey("x") ? string(u, "x") : null,
                            number(u, "n")));
        }
        List<List<String>> keyColumns = new ArrayList<>();
        for (Object column : list(json, "kc")) {
            keyColumns.add(strings(column));
        }
        Map<String, String> fingerprints = new LinkedHashMap<>();
        map(json.get("fp"), "fingerprints")
                .forEach((part, hash) -> fingerprints.put(part, (String) hash));
        return Plan.of(
                string(json, "p"),
                Math.toIntExact(number(json, "sw")),
                Math.toIntExact(number(json, "pi")),
                IntervalSet.parse(string(json, "cs")),
                keyColumns,
                units,
                fingerprints);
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
        List<String> strings = new ArrayList<>();
        for (Object item : (List<?>) value) {
            strings.add((String) item);
        }
        return strings;
    }

    private static String string(Map<String, Object> json, String field) {
        Object value = json.get(field);
        if (!(value instanceof String)) {
            throw new IllegalArgumentException(field + " isn't a string");
        }
        return (String) value;
    }

    private static long number(Map<String, Object> json, String field) {
        Object value = json.get(field);
        if (!(value instanceof Long)) {
            throw new IllegalArgumentException(field + " isn't an integer");
        }
        return (Long) value;
    }
}
