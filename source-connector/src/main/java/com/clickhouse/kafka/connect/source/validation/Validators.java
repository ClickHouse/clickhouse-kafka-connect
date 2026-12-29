package com.clickhouse.kafka.connect.source.validation;

import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import com.clickhouse.kafka.connect.source.validation.rules.config.ConfigRules;
import com.clickhouse.kafka.connect.source.validation.rules.plan.PlanRules;
import com.clickhouse.kafka.connect.source.validation.rules.read.ReadRules;
import com.clickhouse.kafka.connect.source.validation.rules.runtime.RuntimeRules;
import com.clickhouse.kafka.connect.source.validation.rules.table.TableRules;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The catalogue: every validator the connector runs, with its built-in rules, in run order. */
public final class Validators {

    private final Map<ValidatorKey<?>, Validator<?>> byKey;

    private Validators(Map<ValidatorKey<?>, Validator<?>> byKey) {
        this.byKey = Collections.unmodifiableMap(byKey);
    }

    public static Validators builtIn() {
        return new Validators(new LinkedHashMap<>())
                .register(ValidatorKey.CONFIG, ConfigRules.settings())
                .register(ValidatorKey.TRANSFORM, ConfigRules.transform())
                .register(ValidatorKey.TABLE, TableRules.table())
                .register(ValidatorKey.COLUMN, TableRules.column())
                .register(ValidatorKey.PLAN, PlanRules.plan())
                .register(ValidatorKey.TASK_CONFIG, PlanRules.taskConfig())
                .register(ValidatorKey.QUERY_INPUT, ReadRules.queryInput())
                .register(ValidatorKey.RESULT, ReadRules.result())
                .register(ValidatorKey.PART_NAME, ReadRules.partName())
                .register(ValidatorKey.ROW, ReadRules.row())
                .register(ValidatorKey.RUNTIME, RuntimeRules.eachPoll(TableRules.table()))
                .register(ValidatorKey.SLICE_PART, RuntimeRules.slicePart())
                .register(ValidatorKey.FRESH_START, RuntimeRules.freshStart());
    }

    /** The validator for {@code key}; every key is registered. */
    @SuppressWarnings("unchecked") // register() pairs each key with a validator of its type
    public <S> Validator<S> get(ValidatorKey<S> key) {
        Validator<?> validator = byKey.get(key);
        if (validator == null) {
            throw new IllegalArgumentException("no validator " + key);
        }
        return (Validator<S>) validator;
    }

    /** The keys in run order. */
    public List<ValidatorKey<?>> keys() {
        return List.copyOf(byKey.keySet());
    }

    /**
     * The catalogue with {@code rules} added after the built-ins of {@code key}. A user rule can't
     * replace a built-in, reuse its id, or go where the exactly-once checks run.
     */
    public <S> Validators with(ValidatorKey<S> key, List<? extends Rule<S>> rules) {
        if (!key.acceptsUserRules()) {
            throw new IllegalArgumentException("rules can't be added to the " + key + " checks");
        }
        Map<ValidatorKey<?>, Validator<?>> copy = new LinkedHashMap<>(byKey);
        copy.put(key, get(key).with(rules));
        return new Validators(copy);
    }

    private <S> Validators register(ValidatorKey<S> key, Validator<S> validator) {
        if (byKey.containsKey(key)) {
            throw new IllegalStateException(key + " is registered twice");
        }
        Map<ValidatorKey<?>, Validator<?>> copy = new LinkedHashMap<>(byKey);
        copy.put(key, validator);
        return new Validators(copy);
    }
}
