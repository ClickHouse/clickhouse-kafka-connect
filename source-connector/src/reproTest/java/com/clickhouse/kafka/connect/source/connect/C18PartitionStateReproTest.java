package com.clickhouse.kafka.connect.source.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.metrics.SourceMetrics;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.Slots;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBacklog;
import com.clickhouse.kafka.connect.source.task.unit.slot.SlotBook;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.management.RuntimeMBeanException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * C18 (part 2 of 2, with {@code task.unit.slot.C18KeySlicesWholeReproTest}): per-task in-memory
 * state grows without eviction. Here: {@code SlotBook}, {@code ProgressView} and the partition
 * MBeans keep one entry per partition ever seen, after the partition is gone.
 *
 * <p>Scenario: a table partitioned by day with a TTL that drops whole old partitions. The task's
 * scans see 30 daily partitions one after the other, each fully delivered (nothing of the task's
 * slot pending), and each dropped by its TTL before the next day's scan. After the last scan only
 * one partition has parts. Now the 29 dropped partitions keep their {@code SlotBook} entry, their
 * {@code ProgressView} backlog (showing their last value) and a registered partition MBean, for the
 * life of the task.
 *
 * <p>{@code SlotBook.delivered} is private, so it is read by reflection: rename it here if the fix
 * renames it.
 *
 * <p>Fails until C18 is fixed.
 */
class C18PartitionStateReproTest {

    private static final String CONNECTOR = "c18-repro";
    private static final int SLOT = 5;
    private static final int DAYS = 30;

    private SourceMetrics metrics;
    private SlotBook book;
    private List<Part> parts;
    private Supplier<List<Part>> scan;

    @BeforeEach
    void scanThirtyDays() {
        metrics = SourceMetrics.register(CONNECTOR, 0, () -> 0L);
        book = new SlotBook(SlotProgress::empty);
        parts = new ArrayList<>();
        scan =
                SlotBacklog.reporting(
                        () -> List.copyOf(parts),
                        List.of(SLOT),
                        p -> IntervalSet.empty(),
                        book,
                        metrics);
        long block = Slots.blockAt(SLOT + 1, 0); // another slot's block: nothing pending here
        for (int day = 1; day <= DAYS; day++) {
            String partition = String.format("202401%02d", day);
            parts.clear(); // the TTL dropped yesterday's partition
            parts.add(
                    new Part(
                            partition + "_" + block + "_" + block + "_0",
                            partition,
                            block,
                            block,
                            0,
                            10,
                            "h"));
            scan.get();
            book.progress(partition, SLOT); // as the slot policies ask on each scan
        }
    }

    @AfterEach
    void closeMetrics() {
        metrics.close();
    }

    @Test
    void aDroppedPartitionLeavesNoBacklogNorMBean() throws Exception {
        String live = String.format("202401%02d", DAYS);
        Set<String> beans =
                ManagementFactory.getPlatformMBeanServer()
                        .queryNames(
                                new ObjectName(
                                        SourceMetrics.DOMAIN
                                                + ":type=partition,connector="
                                                + CONNECTOR
                                                + ",*"),
                                null)
                        .stream()
                        .map(n -> n.getKeyProperty("partition"))
                        .collect(Collectors.toSet());
        Set<String> backlogs = partitionsWithBacklog();
        assertEquals(
                Set.of(live),
                backlogs,
                "C18: ProgressView keeps the backlog of "
                        + (backlogs.size() - 1)
                        + " partitions that have no part any more (never evicted)");
        assertEquals(
                Set.of(live),
                beans,
                "C18: "
                        + (beans.size() - 1)
                        + " partition MBeans stay registered for dropped"
                        + " partitions (unregistered only at close)");
    }

    @Test
    void aDroppedPartitionLeavesNoSlotBookEntry() throws ReflectiveOperationException {
        Set<String> partitions =
                delivered(book).keySet().stream()
                        .map(k -> String.valueOf(k).substring(0, String.valueOf(k).indexOf('/')))
                        .collect(Collectors.toSet());
        assertTrue(
                partitions.size() == 1,
                "C18: SlotBook still holds the progress of "
                        + partitions.size()
                        + " partitions, "
                        + (partitions.size() - 1)
                        + " of them without any part and nothing in flight (never evicted)");
    }

    // ProgressView is package-private: a partition bean's backlog attribute reads it, and fails
    // for a partition whose backlog it no longer holds
    private static Set<String> partitionsWithBacklog() throws JMException {
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        Set<String> held = new HashSet<>();
        for (ObjectName name :
                server.queryNames(
                        new ObjectName(
                                SourceMetrics.DOMAIN
                                        + ":type=partition,connector="
                                        + CONNECTOR
                                        + ",*"),
                        null)) {
            try {
                server.getAttribute(name, "OldestUndeliveredBlock");
                held.add(name.getKeyProperty("partition"));
            } catch (RuntimeMBeanException noBacklog) {
                // the backlog is gone; only the bean is left
            }
        }
        return held;
    }

    private static Map<?, ?> delivered(SlotBook book) throws ReflectiveOperationException {
        Field field = SlotBook.class.getDeclaredField("delivered");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(book);
    }
}
