package com.clickhouse.kafka.connect.source.validation.rules.read;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.PartName;
import com.clickhouse.kafka.connect.source.model.ResultHeader;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;

/**
 * The checks of a read, in the order they run: the values the stored plan brings into the query,
 * then the result's columns, its part names and every row. The plan comes from the offsets topic,
 * which anyone who can write it can change, so only the table's own sort key, plain literals and
 * fixed forms reach the SQL. Every check stops the task at its first problem; the row checks run
 * per row and allocate nothing when a row passes.
 */
public final class ReadRules {

    static final Rule<String> PART_NAME =
            Rule.<String>id("row.part-name")
                    .at(Checkpoint.AFTER_READ)
                    .stop(ReasonCode.IDENTITY)
                    .describe(
                            "the part name the server returned for a row or marker is a valid part name")
                    .when(name -> PartName.problem(name).isPresent())
                    .message(name -> "the server returned " + PartName.problem(name).orElseThrow());

    static final Rule<RowCheck> IN_PARTITION =
            Rule.<RowCheck>id("row.in-partition")
                    .at(Checkpoint.PER_ROW)
                    .stop(ReasonCode.IDENTITY)
                    .describe("the row is in the unit's partition")
                    .when(c -> !c.row().id().partition().equals(c.unit().partition()))
                    .message(c -> c.row() + " isn't in partition " + c.unit().partition());

    static final Rule<RowCheck> INSIDE_PART_RANGE =
            Rule.<RowCheck>id("row.inside-part-range")
                    .at(Checkpoint.PER_ROW)
                    .stop(ReasonCode.RANGE_CHECK)
                    .describe("the row's block is inside its part's block range")
                    .when(
                            c ->
                                    c.row().id().block() < c.part().minBlock()
                                            || c.row().id().block() > c.part().maxBlock())
                    .message(c -> c.row() + " lies outside its part's block range");

    static final Rule<RowCheck> BLOCK_REQUIRED =
            Rule.<RowCheck>id("row.block-required")
                    .at(Checkpoint.PER_ROW)
                    .stop(ReasonCode.IDENTITY)
                    .describe("the row's block is one the unit requires")
                    .when(c -> !c.unit().requiredBlocks().contains(c.row().id().block()))
                    .message(c -> c.row() + " isn't a block of " + c.unit());

    // records the row as seen when it passes, so it runs last
    static final Rule<RowCheck> UNIQUE =
            Rule.<RowCheck>id("row.unique")
                    .at(Checkpoint.PER_ROW)
                    .stop(ReasonCode.IDENTITY)
                    .describe("the row's identity comes back once")
                    .when(c -> !c.markSeen())
                    .message(c -> "row " + c.row().id() + " came back twice in " + c.unit());

    private ReadRules() {}

    public static Validator<QueryInput> queryInput() {
        return Validator.first(
                new ClosedSetCapRule(),
                new KeyIsTableKeyRule(),
                new LiteralCountRule(),
                new LiteralIsPlainRule(),
                new EdgePredicateRule());
    }

    public static Validator<ResultHeader> result() {
        return Validator.first(new ColumnsAsAtTaskStartRule());
    }

    public static Validator<String> partName() {
        return Validator.first(PART_NAME);
    }

    public static Validator<RowCheck> row() {
        return Validator.first(IN_PARTITION, INSIDE_PART_RANGE, BLOCK_REQUIRED, UNIQUE);
    }
}
