package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.PollCycle;
import dev.failsafe.FailsafeExecutor;
import java.time.Clock;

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

    private final Validator<PollCycle> rules;
    private final MetadataSource metadata;
    private final String uuidAtStart;
    private final FailsafeExecutor<PollCycle> retries;
    private final Clock clock;
    private final long intervalMs;
    private long lastCycle = Long.MIN_VALUE;

    private RuntimeGuards(
            Validator<PollCycle> rules,
            MetadataSource metadata,
            String uuidAtStart,
            FailsafeExecutor<PollCycle> retries,
            Clock clock,
            long intervalMs) {
        this.rules = rules;
        this.metadata = metadata;
        this.uuidAtStart = uuidAtStart;
        this.retries = retries;
        this.clock = clock;
        this.intervalMs = intervalMs;
    }

    /**
     * @param uuidAtStart the table's UUID when the task checked it at start
     * @param retries retries temporary failures of the reads, as for unit reads
     */
    static RuntimeGuards of(
            SourceConfig config,
            Validators validators,
            MetadataSource metadata,
            String uuidAtStart,
            FailsafeExecutor<PollCycle> retries,
            Clock clock) {
        return new RuntimeGuards(
                validators.get(ValidatorKey.RUNTIME),
                metadata,
                uuidAtStart,
                retries,
                clock,
                Math.max(config.pollIntervalMs(), MIN_INTERVAL_MS));
    }

    /**
     * Runs a cycle when the last one is at least an interval old.
     *
     * @throws com.clickhouse.kafka.connect.source.error.SourceConnectorException for the first
     *     problem found
     */
    void check() {
        long now = clock.millis();
        if (lastCycle != Long.MIN_VALUE && now - lastCycle < intervalMs) {
            return;
        }
        lastCycle = now;
        PollCycle cycle = retries.get(() -> PollCycle.of(metadata.eligibility(), uuidAtStart));
        Enforcer.running().enforce(rules.validate(cycle));
    }
}
