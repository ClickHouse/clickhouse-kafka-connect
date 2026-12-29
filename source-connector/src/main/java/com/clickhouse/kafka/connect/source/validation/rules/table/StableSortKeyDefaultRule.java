package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;
import java.util.regex.Pattern;

// Any column's value is sent as read. Only a sort-key column matters: the connector cuts the table
// into key ranges, so a key recomputed on every read could put a row in two ranges or in none.
final class StableSortKeyDefaultRule extends AbstractRule<ColumnOfTable> {

    // Functions whose value depends on time, randomness, the server that answers, the read order or
    // external data: recomputed on every read of a part that doesn't store the column.
    private static final Pattern NON_DETERMINISTIC =
            Pattern.compile(
                    "\\b("
                            + "rand\\w*|generateUUID\\w*|generateULID|generateSnowflakeID\\w*"
                            + "|now\\w*|today|yesterday|uptime"
                            + "|hostName|serverUUID|getMacro|currentUser|queryID|initialQueryID"
                            + "|rowNumberInBlock|rowNumberInAllBlocks|blockNumber|blockSize"
                            + "|dictGet\\w*|joinGet\\w*"
                            + ")\\s*\\(");

    StableSortKeyDefaultRule() {
        super(
                "column.stable-sort-key-default",
                Checkpoint.ON_START,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                "a sort-key column with a non-deterministic default is stored in every part");
    }

    @Override
    public Optional<Violation> check(ColumnOfTable c) {
        Column column = c.column();
        boolean computedOnRead =
                (column.defaultKind().equals("DEFAULT")
                                || column.defaultKind().equals("MATERIALIZED"))
                        && c.table().columnsMissingFromSomeParts().contains(column.name())
                        && NON_DETERMINISTIC.matcher(column.defaultExpression()).find();
        if (!column.inSortingKey() || !computedOnRead) {
            return Optional.empty();
        }
        return violation(
                "sort-key column "
                        + column.name()
                        + " has a non-deterministic default ("
                        + column.defaultExpression()
                        + ") that older parts don't store, so its value changes on every read;"
                        + " store it once with ALTER TABLE "
                        + c.table().name()
                        + " MATERIALIZE COLUMN "
                        + column.name());
    }
}
