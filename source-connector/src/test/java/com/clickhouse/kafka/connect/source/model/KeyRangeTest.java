package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class KeyRangeTest {

    @Test
    void keyRangeJsonRoundTrip() {
        KeyRange range =
                KeyRange.between(List.of("7", "'2026-10-01 08:26:54'"), true, List.of("12"));
        assertEquals(range, KeyRange.fromJson(range.toJson()));
        assertEquals(KeyRange.all(), KeyRange.fromJson(KeyRange.all().toJson()));
        KeyRange hot = KeyRange.equalTo(List.of("42"));
        assertEquals(hot, KeyRange.fromJson(hot.toJson()));
    }

    @Test
    void openEndsAreLeftOut() {
        assertEquals(Map.of(), KeyRange.all().toJson());
        assertEquals(
                Map.of("hi", List.of("7")),
                KeyRange.between(List.of(), false, List.of("7")).toJson());
        assertFalse(KeyRange.between(List.of(), false, List.of("7")).lower().isPresent());
    }

    @Test
    void keyValuesAreStoredAsStringsVerbatim() {
        KeyRange range = KeyRange.between(List.of("007", "1e3"), false, List.of("-0"));
        Map<String, Object> json = range.toJson();
        assertEquals(List.of("007", "1e3"), json.get("lo"));
        assertEquals(List.of("-0"), json.get("hi"));
        assertFalse(KeyRange.fromJson(json).lowerExclusive());
    }

    @Test
    void equalityRangeHasNoBounds() {
        assertThrows(
                IllegalArgumentException.class,
                () -> KeyRange.fromJson(Map.of("eq", List.of("1"), "lo", List.of("0"))));
    }

    @Test
    void rejectsUnknownFields() {
        assertThrows(
                IllegalArgumentException.class,
                () -> KeyRange.fromJson(Map.of("lt", List.of("1"))));
    }

    @Test
    void valuesAreCopied() {
        ArrayList<String> lo = new ArrayList<>(List.of("1"));
        KeyRange range = KeyRange.between(lo, false, List.of());
        lo.add("2");
        assertEquals(List.of("1"), range.lower().orElseThrow());
    }

    @Test
    void lowerExclusiveMustBeABoolean() {
        assertThrows(
                IllegalArgumentException.class,
                () -> KeyRange.fromJson(Map.of("lo", List.of("1"), "lx", "true")));
    }

    @Test
    void emptyBoundsAreRefusedInJson() {
        assertThrows(
                IllegalArgumentException.class, () -> KeyRange.fromJson(Map.of("lo", List.of())));
        assertThrows(
                IllegalArgumentException.class, () -> KeyRange.fromJson(Map.of("eq", List.of())));
        assertThrows(IllegalArgumentException.class, () -> KeyRange.fromJson(Map.of("lx", true)));
    }
}
