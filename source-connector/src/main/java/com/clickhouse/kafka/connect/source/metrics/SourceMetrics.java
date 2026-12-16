package com.clickhouse.kafka.connect.source.metrics;

import com.clickhouse.kafka.connect.source.model.TaskEvents;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;
import javax.management.JMException;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One task's JMX metrics, under {@value #DOMAIN}:
 *
 * <ul>
 *   <li>{@code type=task,connector=<name>,task=<id>}: rows read and sent, records sent, tiles done,
 *       snapshot percent done, stale and why;
 *   <li>{@code type=unit-kind,…,kind=<kind>}: units and rows read per unit kind;
 *   <li>{@code type=rule,…,rule=<rule id>}: problems found per check;
 *   <li>{@code type=partition,…,partition=<id>}: undelivered blocks of the task's slots, the oldest
 *       of them and its age.
 * </ul>
 *
 * Registered when the task starts and unregistered when it stops. A bean appears the first time its
 * kind, rule or partition is reported. A JMX failure is logged, never thrown: metrics can't fail a
 * task.
 */
public final class SourceMetrics implements TaskEvents, AutoCloseable {

    public static final String DOMAIN = "kafka.connect.clickhouse.source";

    private static final Logger LOG = LoggerFactory.getLogger(SourceMetrics.class);
    private static final MBeanServer SERVER = ManagementFactory.getPlatformMBeanServer();
    // which copy of a task owns a name: a restarted task may register before the old copy stops
    private static final Map<ObjectName, SourceMetrics> OWNERS = new ConcurrentHashMap<>();
    private static final Pattern NEEDS_QUOTES = Pattern.compile("[,=:\"*?\\\\\\n]|^$");

    private final String keys;
    private final ProgressView progress;
    private final List<ObjectName> registered = new CopyOnWriteArrayList<>();
    private final LongAdder rowsRead = new LongAdder();
    private final LongAdder rowsSent = new LongAdder();
    private final LongAdder recordsSent = new LongAdder();
    private final Map<String, UnitCounts> units = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> violations = new ConcurrentHashMap<>();
    private final Map<String, Boolean> partitions = new ConcurrentHashMap<>();

    private SourceMetrics(String connector, int task, LongSupplier clock) {
        this.keys = ",connector=" + value(connector) + ",task=" + task;
        this.progress = new ProgressView(clock);
    }

    /**
     * @param clock milliseconds, for the age of undelivered blocks
     */
    public static SourceMetrics register(String connector, int task, LongSupplier clock) {
        SourceMetrics metrics = new SourceMetrics(connector, task, clock);
        metrics.register(metrics.name("task", ""), metrics.taskBean());
        return metrics;
    }

    public ProgressView progress() {
        return progress;
    }

    @Override
    public void unitRead(String unitKind, long rows) {
        rowsRead.add(rows);
        String kind = unitKind.toLowerCase(Locale.ROOT);
        UnitCounts counts =
                units.computeIfAbsent(
                        kind,
                        k -> {
                            UnitCounts c = new UnitCounts();
                            register(name("unit-kind", ",kind=" + value(k)), c.bean());
                            return c;
                        });
        counts.units.increment();
        counts.rows.add(rows);
    }

    @Override
    public void sent(long rows, long records) {
        rowsSent.add(rows);
        recordsSent.add(records);
    }

    @Override
    public void violation(String ruleId) {
        violations
                .computeIfAbsent(
                        ruleId,
                        id -> {
                            LongAdder count = new LongAdder();
                            register(
                                    name("rule", ",rule=" + value(id)),
                                    new MetricBean("Problems found by one check")
                                            .add(
                                                    "Violations",
                                                    Long.class,
                                                    "problems found: warnings, retries, the stop",
                                                    count::sum));
                            return count;
                        })
                .increment();
    }

    @Override
    public void tiles(long assigned, long done) {
        progress.tiles(assigned, done);
    }

    @Override
    public void tileDone() {
        progress.tileDone();
    }

    @Override
    public void backlog(String partition, long undeliveredBlocks, long oldestUndeliveredBlock) {
        progress.backlog(partition, undeliveredBlocks, oldestUndeliveredBlock);
        partitions.computeIfAbsent(
                partition,
                p -> {
                    register(name("partition", ",partition=" + value(p)), partitionBean(p));
                    return Boolean.TRUE;
                });
    }

    @Override
    public void stale(String why) {
        progress.stale(why);
    }

    /** Unregisters this task's beans; a newer copy of the task keeps its own. */
    @Override
    public void close() {
        synchronized (OWNERS) {
            for (ObjectName name : registered) {
                if (OWNERS.remove(name, this)) {
                    try {
                        SERVER.unregisterMBean(name);
                    } catch (JMException e) {
                        LOG.warn("unregistering MBean {} failed", name, e);
                    }
                }
            }
        }
        registered.clear();
    }

    private MetricBean taskBean() {
        return new MetricBean("One source task: what it read and sent, and where it is")
                .add("RowsRead", Long.class, "rows of units read whole", rowsRead::sum)
                .add("RowsSent", Long.class, "table rows handed to Connect", rowsSent::sum)
                .add(
                        "RecordsSent",
                        Long.class,
                        "records handed to Connect, control records included",
                        recordsSent::sum)
                .add(
                        "TilesAssigned",
                        Long.class,
                        "snapshot tiles in the task's config",
                        progress::tilesAssigned)
                .add("TilesDone", Long.class, "snapshot tiles committed", progress::tilesDone)
                .add(
                        "SnapshotPercentDone",
                        Long.class,
                        "share of the task's tiles committed",
                        progress::snapshotPercentDone)
                .add(
                        "Stale",
                        Boolean.class,
                        "the config is stale: nothing is sent until the connector plans again",
                        progress::isStale)
                .add("StaleReason", String.class, "why the config is stale", progress::staleReason);
    }

    private MetricBean partitionBean(String partition) {
        return new MetricBean("One partition's undelivered blocks in the task's slots")
                .add(
                        "UndeliveredBlocks",
                        Long.class,
                        "blocks still to be delivered, as of the last scan",
                        () -> backlog(partition).undeliveredBlocks())
                .add(
                        "OldestUndeliveredBlock",
                        Long.class,
                        "the lowest undelivered block, -1 when none",
                        () -> backlog(partition).oldestUndeliveredBlock())
                .add(
                        "OldestUndeliveredAgeMs",
                        Long.class,
                        "how long the oldest undelivered block has waited, since this task saw it",
                        () -> progress.oldestUndeliveredAgeMs(partition));
    }

    private ProgressView.Backlog backlog(String partition) {
        return progress.backlog(partition).orElseThrow();
    }

    private ObjectName name(String type, String extra) {
        try {
            return new ObjectName(DOMAIN + ":type=" + type + keys + extra);
        } catch (JMException e) {
            throw new IllegalStateException("a quoted value always makes a valid name", e);
        }
    }

    // A newer copy of the task replaces the bean of an older one still registered. One lock for
    // every copy (registration is rare), and ownership only once registered, so two copies
    // starting together can't leave a bean that neither of them unregisters.
    private void register(ObjectName name, MetricBean bean) {
        try {
            synchronized (OWNERS) {
                if (SERVER.isRegistered(name)) {
                    SERVER.unregisterMBean(name);
                }
                SERVER.registerMBean(bean, name);
                OWNERS.put(name, this);
                registered.add(name);
            }
        } catch (JMException e) {
            LOG.warn("registering MBean {} failed", name, e);
        }
    }

    private static String value(String raw) {
        return NEEDS_QUOTES.matcher(raw).find() ? ObjectName.quote(raw) : raw;
    }

    private static final class UnitCounts {
        final LongAdder units = new LongAdder();
        final LongAdder rows = new LongAdder();

        MetricBean bean() {
            return new MetricBean("Units read whole, of one kind")
                    .add("UnitsRead", Long.class, "units read whole", units::sum)
                    .add("RowsRead", Long.class, "rows of those units", rows::sum);
        }
    }
}
