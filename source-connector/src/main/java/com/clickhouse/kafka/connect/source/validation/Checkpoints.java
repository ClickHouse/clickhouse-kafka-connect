package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rule.ValidationReport;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConnectorSettings;
import com.clickhouse.kafka.connect.source.validation.rules.config.Transform;
import com.clickhouse.kafka.connect.source.validation.rules.table.ColumnOfTable;
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * What the Connect callbacks check, each as one report: the subject and its parts (a table's
 * columns, the settings' transforms) run through their validators in catalogue order.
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

    private <S> List<Violation> violations(ValidatorKey<S> key, S subject) {
        return validators.get(key).validate(subject).violations();
    }
}
