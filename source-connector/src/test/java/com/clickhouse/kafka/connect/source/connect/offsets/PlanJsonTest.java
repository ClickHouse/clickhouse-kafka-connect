package com.clickhouse.kafka.connect.source.connect.offsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PlanJsonTest {

    private static Plan samplePlan() {
        Map<String, String> fingerprints = new LinkedHashMap<>();
        fingerprints.put("202610_67_131_2", "b2");
        fingerprints.put("202610_1_65_3", "a1");
        return Plan.of(
                "202610",
                0,
                0,
                IntervalSet.parse("1-65,67-131"),
                List.of(List.of("tenant", "UInt32"), List.of("ts", "DateTime")),
                List.of(
                        PlanUnit.tile(0, KeyRange.between(List.of(), false, List.of("7")), 89_600),
                        PlanUnit.tile(1, KeyRange.between(List.of("7"), false, List.of()), 90_112),
                        PlanUnit.tile(2, KeyRange.all(), "isNull(tenant)", 120),
                        PlanUnit.stream(3, KeyRange.equalTo(List.of("42")), 4_000_000)),
                fingerprints);
    }

    @Test
    void writeIsCanonical() {
        Plan small =
                Plan.of(
                        "202610",
                        1,
                        0,
                        IntervalSet.range(1, 3),
                        List.of(List.of("id", "UInt64")),
                        List.of(PlanUnit.tile(0, KeyRange.all(), 3)),
                        Map.of("202610_1_3_1", "f"));
        assertEquals(
                "{\"cs\":\"1-3\",\"fp\":{\"202610_1_3_1\":\"f\"},\"kc\":[[\"id\",\"UInt64\"]],"
                        + "\"p\":\"202610\",\"pi\":0,\"sw\":1,"
                        + "\"u\":[{\"i\":0,\"k\":\"T\",\"n\":3,\"r\":{}}]}",
                PlanJson.write(small));
    }

    @Test
    void fingerprintOrderDoesNotChangeTheBytes() {
        Map<String, String> reversed = new LinkedHashMap<>();
        reversed.put("202610_1_65_3", "a1");
        reversed.put("202610_67_131_2", "b2");
        Plan same =
                Plan.of(
                        "202610",
                        0,
                        0,
                        IntervalSet.parse("1-65,67-131"),
                        samplePlan().keyColumns(),
                        samplePlan().units(),
                        reversed);
        assertEquals(PlanJson.write(samplePlan()), PlanJson.write(same));
    }

    @Test
    void planJsonRoundTrip() {
        Plan plan = samplePlan();
        assertEquals(plan, PlanJson.read(PlanJson.write(plan)));
    }

    @Test
    void hashIsStableForTheStoredString() {
        assertEquals("44136fa355b3678a1146ad16f7e8649e", PlanHash.of("{}"));
        assertEquals(
                "6d05a5b0e24e020cb89d85f108ad08b4",
                PlanHash.of("{\"cs\":\"1-3\",\"p\":\"202610\"}"));
    }

    @Test
    void hashChangesWithAnyByte() {
        String json = PlanJson.write(samplePlan());
        assertNotEquals(PlanHash.of(json), PlanHash.of(json.replace("89600", "89601")));
    }

    @Test
    void planOverTheUnitLimitIsRefused() {
        List<PlanUnit> units = new ArrayList<>();
        for (int i = 0; i <= Plan.MAX_UNITS; i++) {
            units.add(PlanUnit.tile(i, KeyRange.all(), 1));
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> Plan.of("p", 0, 0, IntervalSet.of(1), List.of(), units, Map.of()));
    }

    @Test
    void readRejectsUnknownFields() {
        String json = PlanJson.write(samplePlan()).replace("{\"cs\"", "{\"zz\":1,\"cs\"");
        assertThrows(IllegalArgumentException.class, () -> PlanJson.read(json));
    }

    @Test
    void readRejectsMalformedJson() {
        assertThrows(IllegalArgumentException.class, () -> PlanJson.read("{\"cs\":"));
    }

    @Test
    void keyColumnsAreUnmodifiable() {
        assertThrows(
                UnsupportedOperationException.class,
                () -> samplePlan().keyColumns().add(List.of()));
    }
}
