package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.ReaderColumns;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The checks a table must pass before the connector reads it exactly once, in the order they run.
 * Each problem is one sentence that names the fix; the connector refuses to start while any is
 * left. A missing table is the only problem reported. Each column reports its first problem.
 */
public final class TableRules {

    private static final Set<String> ENGINES =
            Set.of("MergeTree", "ReplicatedMergeTree", "SharedMergeTree");

    private static final Pattern AGGREGATE_STATE =
            Pattern.compile("(?<!Simple)AggregateFunction\\(");

    static final Rule<TableSnapshot> EXISTS =
            Rule.<TableSnapshot>id("table.exists")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("the table exists")
                    .when(t -> t.table().isEmpty())
                    .message(t -> "table " + t.name() + " not found");

    static final Rule<TableSnapshot> ENGINE =
            Rule.<TableSnapshot>id("table.engine")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("the engine is MergeTree, ReplicatedMergeTree or SharedMergeTree")
                    .when(
                            t ->
                                    t.table()
                                            .map(TableInfo::engine)
                                            .filter(e -> !ENGINES.contains(e))
                                            .isPresent())
                    .message(
                            t ->
                                    "engine "
                                            + t.table().orElseThrow().engine()
                                            + " isn't supported: only MergeTree, ReplicatedMergeTree"
                                            + " and SharedMergeTree keep every inserted row as written");

    static final Rule<TableSnapshot> ATOMIC_DATABASE =
            Rule.<TableSnapshot>id("table.database-engine")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("the database isn't Ordinary")
                    .when(t -> "Ordinary".equals(t.databaseEngine()))
                    .message(
                            t ->
                                    "the database of "
                                            + t.name()
                                            + " uses the Ordinary engine, which has no stable"
                                            + " table identity; move the table to an Atomic database");

    static final Rule<TableSnapshot> NO_LEGACY_PARTS =
            Rule.<TableSnapshot>id("table.legacy-parts")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("no active merged part lacks the block columns")
                    .when(t -> !t.legacyParts().isEmpty())
                    .message(
                            t ->
                                    t.legacyParts().size()
                                            + " part(s) were merged before the block settings were"
                                            + " on; rewrite them once with OPTIMIZE TABLE "
                                            + t.name()
                                            + " FINAL (on 26.x: ALTER TABLE "
                                            + t.name()
                                            + " REWRITE PARTS)");

    static final Rule<ColumnOfTable> NO_RESERVED_NAME =
            Rule.<ColumnOfTable>id("column.reserved-name")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe(
                            "the name isn't one the reader uses (`__p`, `__part`, `_block_number`, …)")
                    .when(c -> ReaderColumns.RESERVED.contains(c.column().name()))
                    .message(
                            c ->
                                    "column "
                                            + c.column().name()
                                            + " has a name the connector uses for its own reads;"
                                            + " rename it");

    // Only a column that is sent matters: MATERIALIZED, ALIAS and EPHEMERAL are never read.
    // SimpleAggregateFunction(f, T) holds plain values of T and is sent as T.
    static final Rule<ColumnOfTable> NO_AGGREGATE_STATE =
            Rule.<ColumnOfTable>id("column.aggregate-state")
                    .at(Checkpoint.ON_START)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("a sent column doesn't hold aggregate states")
                    .when(
                            c ->
                                    c.column().isSelected()
                                            && AGGREGATE_STATE.matcher(c.column().type()).find())
                    .message(
                            c ->
                                    "column "
                                            + c.column().name()
                                            + " holds aggregate states ("
                                            + c.column().type()
                                            + "), which can't be sent as values");

    private TableRules() {}

    public static Validator<TableSnapshot> table() {
        return Validator.all(
                EXISTS, ENGINE, ATOMIC_DATABASE, new BlockSettingsOnRule(), NO_LEGACY_PARTS);
    }

    /** Each column reports its first problem. */
    public static Validator<ColumnOfTable> column() {
        return Validator.first(
                NO_RESERVED_NAME,
                NO_AGGREGATE_STATE,
                new MappableTypeRule(),
                new ConverterCapabilityRule(),
                new StableSortKeyDefaultRule());
    }
}
