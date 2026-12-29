package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import com.clickhouse.kafka.connect.source.model.PartEvent;
import com.clickhouse.kafka.connect.source.model.PartEvent.Type;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** The ATTACH guard acts on positive evidence only (regression B6, F2). */
class AttachRuleTest {

    private final AttachRule rule = new AttachRule();

    private String version = "25.8.3.1";
    private List<PartEvent> events = List.of();
    private List<LoggedStatement> statements = List.of();

    private Optional<Violation> check() {
        return rule.check(
                Cycles.of()
                        .server(version, "26.8")
                        .partEvents(events)
                        .statements(statements)
                        .build());
    }

    private static PartEvent event(String part, Type type, long rows) {
        return new PartEvent(part, type, rows);
    }

    @Test
    void attachNeedsPositiveEvidence() {
        assertEquals(Optional.empty(), check(), "no events: nothing to act on");
        events = List.of(event("202611_1_1_0", Type.NEW_PART, 10));
        assertEquals(Optional.empty(), check(), "an insert");
        events =
                List.of(
                        event("202611_1_1_0", Type.NEW_PART, 10),
                        event("202611_2_2_0", Type.NEW_PART, 10),
                        event("202611_1_2_1", Type.MERGE_PARTS, 20),
                        event("202611_1_2_1_3", Type.MUTATE_PART, 19));
        assertEquals(Optional.empty(), check(), "inserts, a merge and a mutation");
    }

    @Test
    void aMergedPartCreatedAsNewPartStops() {
        events = List.of(event("202611_4_4_1", Type.NEW_PART, 3));
        Violation violation = check().orElseThrow();
        assertEquals("runtime.attach", violation.ruleId());
        assertEquals(ReasonCode.ATTACH, violation.reason());
        assertTrue(violation.message().contains("202611_4_4_1"), violation.message());
        assertTrue(violation.message().contains("26.8"), violation.message());
    }

    @Test
    void aNewPartThatAnotherReplicaMergedIsNotAnAttach() {
        events =
                List.of(
                        event("202611_1_4_1", Type.NEW_PART, 40),
                        event("202611_1_4_1", Type.MERGE_PARTS, 40));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void downloadedPartIsNotAnAttach() {
        // a lagging replica fetches a merged part whose merge record it never logged
        events = List.of(event("202611_1_9_2", Type.DOWNLOAD_PART, 90));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void dropRangePlaceholderIsNotAnAttach() {
        // TRUNCATE, DROP PARTITION and DROP PART log an empty covering part (25.8)
        events =
                List.of(
                        event("1_1_1_1", Type.NEW_PART, 0),
                        event("1_3_3_1", Type.NEW_PART, 0),
                        event("3_5_5_1", Type.NEW_PART, 0));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void anAttachStatementIntoTheTableStops() {
        // an attached part of level 0 looks like an insert in the part log
        statements =
                List.of(
                        new LoggedStatement(
                                "ALTER TABLE shop.orders ATTACH PARTITION tuple() FROM shop.src",
                                "default"));
        Violation violation = check().orElseThrow();
        assertEquals(ReasonCode.ATTACH, violation.reason());
        assertTrue(violation.message().contains("ATTACH PARTITION"), violation.message());
    }

    @Test
    void copyingFromTheTableIsNotAnAttach() {
        statements =
                List.of(
                        new LoggedStatement(
                                "ALTER TABLE shop.backup ATTACH PARTITION 1 FROM shop.orders",
                                "default"));
        assertEquals(Optional.empty(), check());
    }

    @Test
    void fromTheSafeVersionOnAttachesAreNotChecked() {
        events = List.of(event("202611_4_4_1", Type.NEW_PART, 3));
        version = "26.8.1.1";
        assertEquals(Optional.empty(), check());
        version = "27.1.2.3";
        assertEquals(Optional.empty(), check());
        version = "26.7.9.9";
        assertTrue(check().isPresent());
    }
}
