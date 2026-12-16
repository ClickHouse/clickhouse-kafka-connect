package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.SlotProgress;
import com.clickhouse.kafka.connect.source.model.TableHistory;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.PollCycle;
import dev.failsafe.FailsafeExecutor;
import java.time.Clock;
import java.util.List;
import java.util.function.Function;

/**
 * Runs the running checks ({@code EACH_POLL}) from the poll loop, at most once per interval: reads
 * what they need in one go, with the reads' retries, and stops the task on the first problem.
 */
final class RuntimeGuards {

    /**
     * The shortest time between two cycles. The part and query logs the checks read are flushed
     * every 7.5 s by default, so checking more often finds nothing new and only adds load.
     */
    static final long MIN_INTERVAL_MS = 5_000;

    /**
     * How far back the first cycle of a task reads the logs: longer than Connect's default {@code
     * scheduled.rebalance.max.delay.ms} (5 min), so what happened while a lost worker's tasks
     * waited to move is still seen.
     */
    static final long FIRST_LOOKBACK_S = 600;

    /** Later cycles read back to the last one plus this: logs are flushed late, clocks differ. */
    static final long OVERLAP_S = 60;

    private static final long MS_PER_S = 1_000;

    private final SourceConfig config;
    private final Validator<PollCycle> rules;
    private final MetadataSource metadata;
    private final TableHistory history;
    private final TableInfo tableAtStart;
    private final String serverVersion;
    private final FailsafeExecutor<PollCycle> retries;
    private final Clock clock;
    private final long intervalMs;
    private long lastCycle = Long.MIN_VALUE;

    private RuntimeGuards(
            SourceConfig config,
            Validator<PollCycle> rules,
            MetadataSource metadata,
            TableHistory history,
            TableInfo tableAtStart,
            String serverVersion,
            FailsafeExecutor<PollCycle> retries,
            Clock clock) {
        this.config = config;
        this.rules = rules;
        this.metadata = metadata;
        this.history = history;
        this.tableAtStart = tableAtStart;
        this.serverVersion = serverVersion;
        this.retries = retries;
        this.clock = clock;
        this.intervalMs = Math.max(config.pollIntervalMs(), MIN_INTERVAL_MS);
    }

    /**
     * @param tableAtStart the table as the task checked it at start
     * @param serverVersion {@code version()} of the server
     * @param retries retries temporary failures of the reads, as for unit reads
     */
    static RuntimeGuards of(
            SourceConfig config,
            Validators validators,
            MetadataSource metadata,
            TableHistory history,
            TableInfo tableAtStart,
            String serverVersion,
            FailsafeExecutor<PollCycle> retries,
            Clock clock) {
        return new RuntimeGuards(
                config,
                validators.get(ValidatorKey.RUNTIME),
                metadata,
                history,
                tableAtStart,
                serverVersion,
                retries,
                clock);
    }

    /** Whether slots keep part fingerprints, for the block-reuse check. */
    boolean fingerprintsSlots() {
        return tableAtStart.reusesBlockNumbers();
    }

    /**
     * Runs a cycle when the last one is at least an interval old.
     *
     * @param slotsIn this task's slots' progress in the partitions of the given parts
     * @param plans the plans this task holds
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException for the first
     *     problem found
     */
    void check(Function<List<Part>, List<SlotProgress>> slotsIn, List<Plan> plans) {
        long now = clock.millis();
        if (lastCycle != Long.MIN_VALUE && now - lastCycle < intervalMs) {
            return;
        }
        long lookbackSeconds =
                lastCycle == Long.MIN_VALUE
                        ? FIRST_LOOKBACK_S
                        : (now - lastCycle) / MS_PER_S + OVERLAP_S;
        lastCycle = now;
        PollCycle cycle = retries.get(() -> read(lookbackSeconds, slotsIn, plans));
        Enforcer.running().enforce(rules.validate(cycle));
    }

    // the part log is read only where ATTACH is checked (below the safe version), the parts only
    // where block numbers can be reused
    private PollCycle read(
            long lookbackSeconds,
            Function<List<Part>, List<SlotProgress>> slotsIn,
            List<Plan> plans) {
        String safeVersion = config.failOnAttachBelowVersion();
        List<Part> parts = tableAtStart.reusesBlockNumbers() ? metadata.activeParts() : List.of();
        return PollCycle.builder(config.database(), config.table())
                .table(metadata.eligibility(), tableAtStart.uuid())
                .server(serverVersion, safeVersion)
                .statements(history.statements(lookbackSeconds))
                .partEvents(
                        PollCycle.attachChecked(serverVersion, safeVersion)
                                ? history.partEvents(lookbackSeconds)
                                : List.of())
                .blocks(parts, parts.isEmpty() ? List.of() : slotsIn.apply(parts), plans)
                .build();
    }
}
