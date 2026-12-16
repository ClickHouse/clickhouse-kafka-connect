package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.validation.rules.read.QueryInput;

/**
 * Names one validator in the catalogue, typed by what it checks: {@code get(ROW)} is a {@code
 * Validator<RowCheck>}.
 *
 * @param <S> what the validator checks
 */
public final class ValidatorKey<S> {

    public static final ValidatorKey<QueryInput> QUERY_INPUT =
            new ValidatorKey<>("query-input", false);
    public static final ValidatorKey<ResultHeader> RESULT = new ValidatorKey<>("result", false);
    public static final ValidatorKey<String> PART_NAME = new ValidatorKey<>("part-name", false);
    public static final ValidatorKey<RowCheck> ROW = new ValidatorKey<>("row", false);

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
     * stored state, query input, the result and its rows.
     */
    public boolean acceptsUserRules() {
        return userRules;
    }

    @Override
    public String toString() {
        return name;
    }
}
