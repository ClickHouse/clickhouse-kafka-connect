package com.clickhouse.kafka.connect.source.model;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.error.IncompleteReadException;
import com.clickhouse.kafka.connect.source.error.SourceConnectorException;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The checks every row of a read must pass, in the order they run: it belongs to the unit, lies in
 * its part's block range, is in a required block, and comes back once. A failed check stops the
 * task; each rule names the stop it raises. Called per row, so a check allocates nothing.
 */
public final class ReadResultRules {

    /** One check of a row read for a unit. */
    interface RowRule {
        String id();

        /** Empty when the row passes. {@code seen} holds the rows already read. */
        Optional<String> check(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen);

        SourceConnectorException stop(String problem);
    }

    /** Runs before the row rules: the part name the server returned must be a part name. */
    static final String PART_NAME_ID = "row.part-name";

    static final List<RowRule> ROW =
            List.of(new InPartition(), new InsidePartRange(), new BlockRequired(), new Unique());

    private ReadResultRules() {}

    /**
     * @throws SourceConnectorException naming the first rule the row breaks
     */
    static void requireRow(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen) {
        for (RowRule rule : ROW) {
            Optional<String> problem = rule.check(unit, row, part, seen);
            if (problem.isPresent()) {
                throw rule.stop(problem.get());
            }
        }
    }

    static final class InPartition implements RowRule {
        @Override
        public String id() {
            return "row.in-partition";
        }

        @Override
        public Optional<String> check(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen) {
            return row.id().partition().equals(unit.partition())
                    ? Optional.empty()
                    : Optional.of(row + " isn't in partition " + unit.partition());
        }

        @Override
        public SourceConnectorException stop(String problem) {
            return new IdentityConflictException(problem);
        }
    }

    static final class InsidePartRange implements RowRule {
        @Override
        public String id() {
            return "row.inside-part-range";
        }

        @Override
        public Optional<String> check(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen) {
            long block = row.id().block();
            return block >= part.minBlock() && block <= part.maxBlock()
                    ? Optional.empty()
                    : Optional.of(row + " lies outside its part's block range");
        }

        @Override
        public SourceConnectorException stop(String problem) {
            return new IncompleteReadException(problem);
        }
    }

    static final class BlockRequired implements RowRule {
        @Override
        public String id() {
            return "row.block-required";
        }

        @Override
        public Optional<String> check(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen) {
            return unit.requiredBlocks().contains(row.id().block())
                    ? Optional.empty()
                    : Optional.of(row + " isn't a block of " + unit);
        }

        @Override
        public SourceConnectorException stop(String problem) {
            return new IdentityConflictException(problem);
        }
    }

    // records the row as seen when it passes
    static final class Unique implements RowRule {
        @Override
        public String id() {
            return "row.unique";
        }

        @Override
        public Optional<String> check(ReadUnit unit, ReadRow row, PartName part, Set<RowId> seen) {
            return seen.add(row.id())
                    ? Optional.empty()
                    : Optional.of("row " + row.id() + " came back twice in " + unit);
        }

        @Override
        public SourceConnectorException stop(String problem) {
            return new IdentityConflictException(problem);
        }
    }
}
