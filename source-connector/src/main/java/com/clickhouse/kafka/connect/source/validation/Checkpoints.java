package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.convert.ConverterChain;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.Part;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PollCycle;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.TaskEvents;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConfigRules;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConnectorSettings;
import com.clickhouse.kafka.connect.source.validation.rules.config.Transform;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedPlan;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedTaskConfig;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.FreshStart;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.SliceRead;
import com.clickhouse.kafka.connect.source.validation.rules.table.ColumnOfTable;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.ToLongFunction;

/**
 * What the Connect callbacks check, each as one report: the subject and its parts (a table's
 * columns, the settings' transforms) run through their validators in catalogue order. The {@code
 * require…} methods build each check's subject from what the caller has, and enforce the report as
 * the callback does, so callers outside {@code validation} don't build the rules' inputs. {@link
 * PollCycle} is the one input the caller builds itself: it collects what a cycle reads.
 */
public final class Checkpoints {

    private final Validators validators;

    public Checkpoints(Validators validators) {
        this.validators = validators;
    }

    /** {@code validate()} and {@code start()}: the Connect settings and each transform. */
    public ValidationReport settings(Map<String, String> props, String workerVersion) {
        ConnectorSettings settings = new ConnectorSettings(props, workerVersion);
        List<Violation> found = new ArrayList<>(violations(ValidatorKey.CONFIG, settings));
        for (Transform transform : settings.transforms()) {
            found.addAll(violations(ValidatorKey.TRANSFORM, transform));
        }
        return ValidationReport.of(found);
    }

    /**
     * Connector and task start: the table, then each column as {@code format} sends it. A missing
     * table is all it reports.
     */
    public ValidationReport table(TableSnapshot table, RecordFormat format) {
        if (table.table().isEmpty()) {
            // table.exists runs first, and later rules may assume the table is there
            return validators
                    .get(ValidatorKey.TABLE)
                    .firstViolation(table)
                    .map(v -> ValidationReport.of(List.of(v)))
                    .orElseThrow();
        }
        List<Violation> found = new ArrayList<>(violations(ValidatorKey.TABLE, table));
        for (Column column : table.columns()) {
            found.addAll(violations(ValidatorKey.COLUMN, new ColumnOfTable(column, table, format)));
        }
        return ValidationReport.of(found);
    }

    /** {@code start()}: the Connect settings and each transform, enforced at start. */
    public void requireSettings(Map<String, String> props, String workerVersion) {
        Enforcer.atStart().enforce(settings(props, workerVersion));
    }

    /**
     * {@code validate()}: the blocking problems of the settings by the setting they're shown
     * against; warnings are logged.
     */
    public Map<String, List<String>> settingErrors(
            Map<String, String> props, String workerVersion) {
        return Enforcer.forConfig(settings(props, workerVersion), ConfigRules::settingOf);
    }

    /** Whether the settings let the connector end each transaction itself, as it must. */
    public static boolean definesTransactionBoundaries(Map<String, String> props) {
        return ConfigRules.definesTransactionBoundaries(props);
    }

    /**
     * Connector start: the table, and its columns as {@code converters} and the settings send them,
     * enforced at start.
     *
     * @throws com.clickhouse.kafka.connect.source.error.IneligibleTableException listing every
     *     problem the table has
     */
    public void requireTable(TableSnapshot table, ConverterChain converters, SourceConfig config) {
        Enforcer.atStart().enforce(table(table, RecordFormat.of(converters, config)));
    }

    /** As {@link #requireTable(TableSnapshot, ConverterChain, SourceConfig)}, at task start. */
    public void requireTable(
            TableSnapshot table,
            ConverterChain converters,
            SourceConfig config,
            TaskEvents events) {
        Enforcer.atStart(events).enforce(table(table, RecordFormat.of(converters, config)));
    }

    /**
     * Plans about to be frozen in the task configs, each with the size of its offset entry, every
     * problem enforced at start in one report.
     *
     * @param maxRows W
     * @param entryBytes the size of a plan's offset entry as Connect will write it
     * @param maxEntryBytes the offset value cap
     */
    public void requirePlans(
            List<Plan> plans, long maxRows, ToLongFunction<Plan> entryBytes, long maxEntryBytes) {
        List<Violation> found = new ArrayList<>();
        for (Plan plan : plans) {
            found.addAll(
                    violations(
                            ValidatorKey.PLAN,
                            new PlannedPlan(
                                    plan, maxRows, entryBytes.applyAsLong(plan), maxEntryBytes)));
        }
        Enforcer.atStart().enforce(ValidationReport.of(found));
    }

    /**
     * The task configs about to be handed to Connect, by their size in the config topic, every
     * problem enforced at start in one report.
     *
     * @param recordBytes each task's config size, by task id
     * @param maxRecordBytes the most a config record may take
     */
    public void requireTaskConfigs(List<Long> recordBytes, long maxRecordBytes) {
        List<Violation> found = new ArrayList<>();
        for (int task = 0; task < recordBytes.size(); task++) {
            found.addAll(
                    violations(
                            ValidatorKey.TASK_CONFIG,
                            new PlannedTaskConfig(
                                    task,
                                    recordBytes.size(),
                                    recordBytes.get(task),
                                    maxRecordBytes)));
        }
        Enforcer.atStart().enforce(ValidationReport.of(found));
    }

    /**
     * The total-loss tripwire at connector start, enforced at start.
     *
     * @param epoch the configured epoch
     * @param latestEpochInTopics the highest epoch of the connector's records at the end of its
     *     topics, if it found any
     * @param progressCommitted whether the offsets hold any committed progress of the table
     */
    public void requireFreshStart(
            String topic, long epoch, OptionalLong latestEpochInTopics, boolean progressCommitted) {
        Enforcer.atStart()
                .enforce(
                        validators
                                .get(ValidatorKey.FRESH_START)
                                .validate(
                                        new FreshStart(
                                                topic,
                                                epoch,
                                                latestEpochInTopics,
                                                progressCommitted)));
    }

    /**
     * Before a key slice of {@code block} is read from {@code part}: the part must be the one the
     * slice plan was cut from. Enforced while running.
     */
    public void requireSlicePart(Plan slicePlan, long block, Part part) {
        Enforcer.running()
                .enforce(
                        validators
                                .get(ValidatorKey.SLICE_PART)
                                .validate(new SliceRead(slicePlan, block, part)));
    }

    /** One cycle of the running checks ({@code EACH_POLL}), enforced while running. */
    public void requirePollCycle(PollCycle cycle) {
        Enforcer.running().enforce(validators.get(ValidatorKey.RUNTIME).validate(cycle));
    }

    private <S> List<Violation> violations(ValidatorKey<S> key, S subject) {
        return validators.get(key).validate(subject).violations();
    }
}
