package com.clickhouse.kafka.connect.source.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.management.ManagementFactory;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class SourceMetricsTest {

    private static final MBeanServer SERVER = ManagementFactory.getPlatformMBeanServer();
    private static final String DOMAIN = "kafka.connect.clickhouse.source";

    private final AtomicLong now = new AtomicLong(0);
    private SourceMetrics metrics = SourceMetrics.register("orders-source", 3, now::get);

    @AfterEach
    void close() {
        metrics.close();
    }

    private static Object attribute(String name, String attribute) throws Exception {
        return SERVER.getAttribute(new ObjectName(name), attribute);
    }

    private static String bean(String type, String extra) {
        return DOMAIN + ":type=" + type + ",connector=orders-source,task=3" + extra;
    }

    @Test
    void theTaskBeanCountsRowsAndRecords() throws Exception {
        metrics.unitRead("SNAPSHOT_TILE", 900);
        metrics.unitRead("INCREMENTAL_FRESH", 100);
        metrics.sent(1_000, 1_000);
        metrics.sent(0, 1);
        String task = bean("task", "");
        assertEquals(1_000L, attribute(task, "RowsRead"));
        assertEquals(1_000L, attribute(task, "RowsSent"));
        assertEquals(1_001L, attribute(task, "RecordsSent"));
    }

    @Test
    void unitsAreCountedByKind() throws Exception {
        metrics.unitRead("SNAPSHOT_TILE", 900);
        metrics.unitRead("SNAPSHOT_TILE", 800);
        String kind = bean("unit-kind", ",kind=snapshot_tile");
        assertEquals(2L, attribute(kind, "UnitsRead"));
        assertEquals(1_700L, attribute(kind, "RowsRead"));
    }

    @Test
    void violationsAreCountedByRuleId() throws Exception {
        metrics.violation("planning.unit-row-limit");
        metrics.violation("planning.unit-row-limit");
        assertEquals(2L, attribute(bean("rule", ",rule=planning.unit-row-limit"), "Violations"));
    }

    @Test
    void lagAndProgressAreShownPerPartitionAndTask() throws Exception {
        metrics.tiles(4, 1);
        metrics.tileDone();
        metrics.backlog("202401", 3, 17);
        now.addAndGet(2_000);
        String partition = bean("partition", ",partition=202401");
        assertEquals(3L, attribute(partition, "UndeliveredBlocks"));
        assertEquals(17L, attribute(partition, "OldestUndeliveredBlock"));
        assertEquals(2_000L, attribute(partition, "OldestUndeliveredAgeMs"));
        String task = bean("task", "");
        assertEquals(2L, attribute(task, "TilesDone"));
        assertEquals(50L, attribute(task, "SnapshotPercentDone"));
        assertEquals(false, attribute(task, "Stale"));
        metrics.stale("plans differ");
        assertEquals(true, attribute(task, "Stale"));
        assertEquals("plans differ", attribute(task, "StaleReason"));
    }

    @Test
    void closeUnregistersEveryBeanOfTheTask() throws Exception {
        metrics.unitRead("SNAPSHOT_TILE", 1);
        metrics.violation("row.unique");
        metrics.backlog("all", 1, 1);
        assertEquals(4, names().size());
        metrics.close();
        assertEquals(Set.of(), names());
    }

    @Test
    void aSecondRegistrationOfTheSameTaskReplacesTheFirst() throws Exception {
        metrics.sent(5, 5);
        SourceMetrics again = SourceMetrics.register("orders-source", 3, now::get);
        assertEquals(0L, attribute(bean("task", ""), "RecordsSent"));
        metrics.close(); // the old copy's close leaves the new copy's beans alone
        assertTrue(SERVER.isRegistered(new ObjectName(bean("task", ""))));
        metrics = again;
    }

    @Test
    void namesWithSpecialCharactersAreQuoted() throws Exception {
        try (SourceMetrics odd = SourceMetrics.register("a,b=c", 0, now::get)) {
            ObjectName name =
                    new ObjectName(
                            DOMAIN
                                    + ":type=task,connector="
                                    + ObjectName.quote("a,b=c")
                                    + ",task=0");
            assertTrue(SERVER.isRegistered(name));
            odd.sent(1, 1);
        }
        assertFalse(
                SERVER.queryNames(new ObjectName(DOMAIN + ":task=0,*"), null).iterator().hasNext());
    }

    private static Set<ObjectName> names() throws Exception {
        return SERVER.queryNames(
                new ObjectName(DOMAIN + ":connector=orders-source,task=3,*"), null);
    }
}
