package com.clickhouse.kafka.connect.source.guard;

import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.MetadataSource;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import com.clickhouse.kafka.connect.source.record.TypeMapping;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Whether the connector can read a table exactly once. Each problem is one sentence that says how
 * to fix it; the connector refuses to start while any is left.
 */
public final class Eligibility {

    // The reader's own result columns and the virtual columns it reads by name.
    private static final Set<String> RESERVED =
            Set.of(
                    "__p",
                    "__b",
                    "__o",
                    "__part",
                    "__s",
                    "__parts",
                    "_part",
                    "_partition_id",
                    "_block_number",
                    "_block_offset");

    private static final Set<String> ENGINES =
            Set.of("MergeTree", "ReplicatedMergeTree", "SharedMergeTree");

    // SimpleAggregateFunction(f, T) holds plain values of T and is sent as T
    private static final Pattern AGGREGATE_STATE =
            Pattern.compile("(?<!Simple)AggregateFunction\\(");

    // Functions whose value depends on time, randomness, the server that answers, the read order
    // or external data: recomputed on every read of a part that doesn't store the column.
    private static final Pattern NON_DETERMINISTIC =
            Pattern.compile(
                    "\\b("
                            + "rand\\w*|generateUUID\\w*|generateULID|generateSnowflakeID\\w*" // random
                            + "|now\\w*|today|yesterday|uptime" // time
                            + "|hostName|serverUUID|getMacro|currentUser|queryID|initialQueryID" // server
                            + "|rowNumberInBlock|rowNumberInAllBlocks|blockNumber|blockSize" // read
                            // order
                            + "|dictGet\\w*|joinGet\\w*" // external data
                            + ")\\s*\\(");

    private Eligibility() {}

    public static List<String> problems(String table, MetadataSource metadata) {
        Optional<TableInfo> info = metadata.table();
        if (info.isEmpty()) {
            return List.of("table " + table + " not found");
        }
        List<String> problems = new ArrayList<>();
        String engine = info.get().engine();
        if (!ENGINES.contains(engine)) {
            problems.add(
                    "engine "
                            + engine
                            + " isn't supported: only MergeTree, ReplicatedMergeTree"
                            + " and SharedMergeTree keep every inserted row as written");
        }
        if ("Ordinary".equals(metadata.databaseEngine())) {
            problems.add(
                    "the database of "
                            + table
                            + " uses the Ordinary engine, which has no stable"
                            + " table identity; move the table to an Atomic database");
        }
        if (!isOn(metadata, "enable_block_number_column")
                || !isOn(metadata, "enable_block_offset_column")) {
            problems.add(
                    "turn on both block settings: ALTER TABLE "
                            + table
                            + " MODIFY SETTING"
                            + " enable_block_number_column = 1, enable_block_offset_column = 1");
        }
        int legacy = metadata.partsWithoutBlockColumns().size();
        if (legacy > 0) {
            problems.add(
                    legacy
                            + " part(s) were merged before the block settings were on; rewrite"
                            + " them once with OPTIMIZE TABLE "
                            + table
                            + " FINAL (on 26.x:"
                            + " ALTER TABLE "
                            + table
                            + " REWRITE PARTS)");
        }
        Set<String> notStoredEverywhere = metadata.columnsMissingFromSomeParts();
        for (Column column : metadata.columns()) {
            columnProblem(table, column, notStoredEverywhere).ifPresent(problems::add);
        }
        return problems;
    }

    /**
     * @throws IneligibleTableException with every problem, if there is any
     */
    public static void requireEligible(String table, MetadataSource metadata) {
        List<String> problems = problems(table, metadata);
        if (!problems.isEmpty()) {
            throw new IneligibleTableException(String.join("; ", problems));
        }
    }

    private static boolean isOn(MetadataSource metadata, String setting) {
        return metadata.mergeTreeSetting(setting)
                .map(v -> v.equals("1") || v.equalsIgnoreCase("true"))
                .orElse(false);
    }

    private static Optional<String> columnProblem(
            String table, Column column, Set<String> notStoredEverywhere) {
        if (RESERVED.contains(column.name())) {
            return Optional.of(
                    "column "
                            + column.name()
                            + " has a name the connector uses for its own reads;"
                            + " rename it");
        }
        // only a column that is sent matters: MATERIALIZED, ALIAS and EPHEMERAL are never read
        if (column.isSelected() && AGGREGATE_STATE.matcher(column.type()).find()) {
            return Optional.of(
                    "column "
                            + column.name()
                            + " holds aggregate states ("
                            + column.type()
                            + "), which can't be sent as values");
        }
        Optional<String> unsupported =
                column.isSelected() ? TypeMapping.unsupported(column.type()) : Optional.empty();
        if (unsupported.isPresent()) {
            return Optional.of(
                    "column "
                            + column.name()
                            + " has type "
                            + column.type()
                            + ", which the connector can't send ("
                            + unsupported.get()
                            + "); change the column's type or leave the table out");
        }
        // Any column's value is sent as read. Only a sort-key column matters: the connector cuts
        // the table into key ranges, so a key recomputed on every read could put a row in two
        // ranges or in none.
        boolean computedOnRead =
                (column.defaultKind().equals("DEFAULT")
                                || column.defaultKind().equals("MATERIALIZED"))
                        && notStoredEverywhere.contains(column.name())
                        && NON_DETERMINISTIC.matcher(column.defaultExpression()).find();
        if (column.inSortingKey() && computedOnRead) {
            return Optional.of(
                    "sort-key column "
                            + column.name()
                            + " has a non-deterministic default ("
                            + column.defaultExpression()
                            + ") that older parts don't store, so its"
                            + " value changes on every read; store it once with ALTER TABLE "
                            + table
                            + " MATERIALIZE COLUMN "
                            + column.name());
        }
        return Optional.empty();
    }
}
