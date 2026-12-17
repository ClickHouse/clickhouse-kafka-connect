package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConnectorSettings;
import com.clickhouse.kafka.connect.source.validation.rules.config.Transform;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedPlan;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlannedTaskConfig;
import com.clickhouse.kafka.connect.source.validation.rules.read.QueryInput;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.FreshStart;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.PollCycle;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.SliceRead;
import com.clickhouse.kafka.connect.source.validation.rules.table.ColumnOfTable;

/**
 * Names one validator in the catalogue, typed by what it checks: {@code get(ROW)} is a {@code
 * Validator<RowCheck>}.
 *
 * @param <S> what the validator checks
 */
public final class ValidatorKey<S> {

    public static final ValidatorKey<ConnectorSettings> CONFIG =
            new ValidatorKey<>("config", false);
    public static final ValidatorKey<Transform> TRANSFORM = new ValidatorKey<>("transform", false);
    public static final ValidatorKey<TableSnapshot> TABLE = new ValidatorKey<>("table", true);
    public static final ValidatorKey<ColumnOfTable> COLUMN = new ValidatorKey<>("column", true);
    public static final ValidatorKey<PlannedPlan> PLAN = new ValidatorKey<>("plan", false);
    public static final ValidatorKey<PlannedTaskConfig> TASK_CONFIG =
            new ValidatorKey<>("task-config", false);
    public static final ValidatorKey<QueryInput> QUERY_INPUT =
            new ValidatorKey<>("query-input", false);
    public static final ValidatorKey<ResultHeader> RESULT = new ValidatorKey<>("result", false);
    public static final ValidatorKey<String> PART_NAME = new ValidatorKey<>("part-name", false);
    public static final ValidatorKey<RowCheck> ROW = new ValidatorKey<>("row", false);
    public static final ValidatorKey<PollCycle> RUNTIME = new ValidatorKey<>("runtime", false);
    public static final ValidatorKey<SliceRead> SLICE_PART =
            new ValidatorKey<>("slice-part", false);
    public static final ValidatorKey<FreshStart> FRESH_START =
            new ValidatorKey<>("fresh-start", false);

    private final String name;
    private final boolean userRules;

    private ValidatorKey(String name, boolean userRules) {
        this.name = name;
        this.userRules = userRules;
    }

    public String name() {
        return name;
    }

    /**
     * Whether a user may add rules here. Never where a check carries the exactly-once guarantee:
     * stored state, query input, the result and its rows. Not yet for the Connect settings: a
     * setting's problem shows against the setting, which a user rule has no way to name yet.
     */
    public boolean acceptsUserRules() {
        return userRules;
    }

    @Override
    public String toString() {
        return name;
    }
}
