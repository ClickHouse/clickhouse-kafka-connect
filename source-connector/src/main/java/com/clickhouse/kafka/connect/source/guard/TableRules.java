package com.clickhouse.kafka.connect.source.guard;

import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.ReaderColumns;
import com.clickhouse.kafka.connect.source.model.Rule;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.record.TypeMapping;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The checks a table must pass before the connector reads it exactly once, in the order they run.
 * Each problem is one sentence that names the fix; the connector refuses to start while any is
 * left. Every column is checked by the column rules, and reports its first problem.
 */
public final class TableRules {

    /** Checks of the table as a whole. */
    static final List<Rule<TableSnapshot>> TABLE =
            List.of(
                    new SupportedEngine(),
                    new AtomicDatabase(),
                    new BlockSettingsOn(),
                    new NoLegacyParts());

    /** Checks of each column; the first problem a column has is reported. */
    static final List<Rule<ColumnOfTable>> COLUMN =
            List.of(
                    new NoReservedName(),
                    new NoAggregateState(),
                    new MappableType(),
                    new StableSortKeyDefault());

    private TableRules() {}

    public static List<String> problems(TableSnapshot snapshot) {
        if (snapshot.table().isEmpty()) {
            return List.of("table " + snapshot.name() + " not found");
        }
        List<String> problems = new ArrayList<>();
        for (Rule<TableSnapshot> rule : TABLE) {
            rule.check(snapshot).ifPresent(problems::add);
        }
        for (Column column : snapshot.columns()) {
            ColumnOfTable subject = new ColumnOfTable(column, snapshot);
            COLUMN.stream()
                    .map(rule -> rule.check(subject))
                    .flatMap(Optional::stream)
                    .findFirst()
                    .ifPresent(problems::add);
        }
        return problems;
    }

    /**
     * @throws IneligibleTableException with every problem, if there is any
     */
    public static void requireEligible(TableSnapshot snapshot) {
        List<String> problems = problems(snapshot);
        if (!problems.isEmpty()) {
            throw new IneligibleTableException(String.join("; ", problems));
        }
    }

    /** A column with the table it belongs to, for the column rules. */
    static final class ColumnOfTable {
        final Column column;
        final TableSnapshot table;

        ColumnOfTable(Column column, TableSnapshot table) {
            this.column = column;
            this.table = table;
        }
    }

    static final class SupportedEngine implements Rule<TableSnapshot> {
        private static final Set<String> ENGINES =
                Set.of("MergeTree", "ReplicatedMergeTree", "SharedMergeTree");

        @Override
        public String id() {
            return "table.engine";
        }

        @Override
        public Optional<String> check(TableSnapshot t) {
            String engine = t.table().orElseThrow().engine();
            return ENGINES.contains(engine)
                    ? Optional.empty()
                    : Optional.of(
                            "engine "
                                    + engine
                                    + " isn't supported: only MergeTree, ReplicatedMergeTree"
                                    + " and SharedMergeTree keep every inserted row as written");
        }
    }

    static final class AtomicDatabase implements Rule<TableSnapshot> {
        @Override
        public String id() {
            return "table.database-engine";
        }

        @Override
        public Optional<String> check(TableSnapshot t) {
            return "Ordinary".equals(t.databaseEngine())
                    ? Optional.of(
                            "the database of "
                                    + t.name()
                                    + " uses the Ordinary engine, which has no stable"
                                    + " table identity; move the table to an Atomic database")
                    : Optional.empty();
        }
    }

    static final class BlockSettingsOn implements Rule<TableSnapshot> {
        @Override
        public String id() {
            return "table.block-settings";
        }

        @Override
        public Optional<String> check(TableSnapshot t) {
            boolean on =
                    MetadataSource.BLOCK_SETTINGS.stream()
                            .allMatch(
                                    s ->
                                            t.setting(s)
                                                    .map(
                                                            v ->
                                                                    v.equals("1")
                                                                            || v.equalsIgnoreCase(
                                                                                    "true"))
                                                    .orElse(false));
            return on
                    ? Optional.empty()
                    : Optional.of(
                            "turn on both block settings: ALTER TABLE "
                                    + t.name()
                                    + " MODIFY SETTING"
                                    + " enable_block_number_column = 1, enable_block_offset_column = 1");
        }
    }

    static final class NoLegacyParts implements Rule<TableSnapshot> {
        @Override
        public String id() {
            return "table.legacy-parts";
        }

        @Override
        public Optional<String> check(TableSnapshot t) {
            int legacy = t.legacyParts().size();
            return legacy == 0
                    ? Optional.empty()
                    : Optional.of(
                            legacy
                                    + " part(s) were merged before the block settings were on;"
                                    + " rewrite them once with OPTIMIZE TABLE "
                                    + t.name()
                                    + " FINAL (on 26.x: ALTER TABLE "
                                    + t.name()
                                    + " REWRITE PARTS)");
        }
    }

    static final class NoReservedName implements Rule<ColumnOfTable> {
        @Override
        public String id() {
            return "column.reserved-name";
        }

        @Override
        public Optional<String> check(ColumnOfTable c) {
            return ReaderColumns.RESERVED.contains(c.column.name())
                    ? Optional.of(
                            "column "
                                    + c.column.name()
                                    + " has a name the connector uses for its own reads;"
                                    + " rename it")
                    : Optional.empty();
        }
    }

    // Only a column that is sent matters: MATERIALIZED, ALIAS and EPHEMERAL are never read.
    // SimpleAggregateFunction(f, T) holds plain values of T and is sent as T.
    static final class NoAggregateState implements Rule<ColumnOfTable> {
        private static final Pattern AGGREGATE_STATE =
                Pattern.compile("(?<!Simple)AggregateFunction\\(");

        @Override
        public String id() {
            return "column.aggregate-state";
        }

        @Override
        public Optional<String> check(ColumnOfTable c) {
            Column column = c.column;
            return column.isSelected() && AGGREGATE_STATE.matcher(column.type()).find()
                    ? Optional.of(
                            "column "
                                    + column.name()
                                    + " holds aggregate states ("
                                    + column.type()
                                    + "), which can't be sent as values")
                    : Optional.empty();
        }
    }

    static final class MappableType implements Rule<ColumnOfTable> {
        @Override
        public String id() {
            return "column.mappable-type";
        }

        @Override
        public Optional<String> check(ColumnOfTable c) {
            Column column = c.column;
            if (!column.isSelected()) {
                return Optional.empty();
            }
            return TypeMapping.unsupported(column.type())
                    .map(
                            reason ->
                                    "column "
                                            + column.name()
                                            + " has type "
                                            + column.type()
                                            + ", which the connector can't send ("
                                            + reason
                                            + "); change the column's type or leave the table out");
        }
    }

    // Any column's value is sent as read. Only a sort-key column matters: the connector cuts the
    // table into key ranges, so a key recomputed on every read could put a row in two ranges or in
    // none.
    static final class StableSortKeyDefault implements Rule<ColumnOfTable> {
        // Functions whose value depends on time, randomness, the server that answers, the read
        // order or external data: recomputed on every read of a part that doesn't store the
        // column.
        private static final Pattern NON_DETERMINISTIC =
                Pattern.compile(
                        "\\b("
                                + "rand\\w*|generateUUID\\w*|generateULID|generateSnowflakeID\\w*"
                                + "|now\\w*|today|yesterday|uptime"
                                + "|hostName|serverUUID|getMacro|currentUser|queryID|initialQueryID"
                                + "|rowNumberInBlock|rowNumberInAllBlocks|blockNumber|blockSize"
                                + "|dictGet\\w*|joinGet\\w*"
                                + ")\\s*\\(");

        @Override
        public String id() {
            return "column.stable-sort-key-default";
        }

        @Override
        public Optional<String> check(ColumnOfTable c) {
            Column column = c.column;
            boolean computedOnRead =
                    (column.defaultKind().equals("DEFAULT")
                                    || column.defaultKind().equals("MATERIALIZED"))
                            && c.table.columnsMissingFromSomeParts().contains(column.name())
                            && NON_DETERMINISTIC.matcher(column.defaultExpression()).find();
            return column.inSortingKey() && computedOnRead
                    ? Optional.of(
                            "sort-key column "
                                    + column.name()
                                    + " has a non-deterministic default ("
                                    + column.defaultExpression()
                                    + ") that older parts don't store, so its value changes on"
                                    + " every read; store it once with ALTER TABLE "
                                    + c.table.name()
                                    + " MATERIALIZE COLUMN "
                                    + column.name())
                    : Optional.empty();
        }
    }
}
