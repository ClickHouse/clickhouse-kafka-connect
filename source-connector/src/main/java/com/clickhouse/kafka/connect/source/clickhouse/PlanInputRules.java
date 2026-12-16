package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.ReadUnit;
import com.clickhouse.kafka.connect.source.model.Rule;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The checks on what a unit read takes from the stored plan, in the order they run. The plan comes
 * from the offsets topic, which anyone who can write it can change, so only the table's own sort
 * key, plain literals and fixed forms reach the SQL. A failed check stops the task.
 */
final class PlanInputRules {

    /**
     * More ranges make the query too large to parse and slow to filter; the planner stays below.
     */
    static final int MAX_CLOSED_SET_RANGES = 1_000;

    /** A unit with the table's sort key, as the rules see it. */
    static final class PlanInput {
        final ReadUnit unit;
        final List<String> sortKey;

        PlanInput(ReadUnit unit, List<String> sortKey) {
            this.unit = unit;
            this.sortKey = sortKey;
        }
    }

    static final List<Rule<PlanInput>> ALL =
            List.of(
                    new ClosedSetCap(),
                    new KeyIsTableKey(),
                    new LiteralCount(),
                    new LiteralIsPlain(),
                    new EdgePredicate());

    private PlanInputRules() {}

    /**
     * @throws IdentityConflictException naming the first problem
     */
    static void require(ReadUnit unit, List<String> sortKey) {
        PlanInput input = new PlanInput(unit, sortKey);
        for (Rule<PlanInput> rule : ALL) {
            Optional<String> problem = rule.check(input);
            if (problem.isPresent()) {
                throw new IdentityConflictException(problem.get());
            }
        }
    }

    private static List<List<String>> keyValues(KeyRange range) {
        List<List<String>> values = new ArrayList<>();
        range.equalToKey().ifPresent(values::add);
        if (range.equalToKey().isEmpty()) {
            range.lower().ifPresent(values::add);
            range.upper().ifPresent(values::add);
        }
        return values;
    }

    static final class ClosedSetCap implements Rule<PlanInput> {
        @Override
        public String id() {
            return "plan.closed-set-cap";
        }

        @Override
        public Optional<String> check(PlanInput p) {
            int ranges = p.unit.requiredBlocks().rangeCount();
            return ranges > MAX_CLOSED_SET_RANGES
                    ? Optional.of(
                            "closed set of " + ranges + " ranges; at most " + MAX_CLOSED_SET_RANGES)
                    : Optional.empty();
        }
    }

    // A prefix is accepted: MODIFY ORDER BY can only append, so an older plan's key is a prefix.
    static final class KeyIsTableKey implements Rule<PlanInput> {
        @Override
        public String id() {
            return "plan.key-is-table-key";
        }

        @Override
        public Optional<String> check(PlanInput p) {
            List<String> planned = p.unit.keyColumns();
            boolean prefix =
                    planned.size() <= p.sortKey.size()
                            && p.sortKey.subList(0, planned.size()).equals(planned);
            return prefix
                    ? Optional.empty()
                    : Optional.of(
                            "plan's key " + planned + " isn't the table's sort key " + p.sortKey);
        }
    }

    static final class LiteralCount implements Rule<PlanInput> {
        @Override
        public String id() {
            return "plan.literal-count";
        }

        @Override
        public Optional<String> check(PlanInput p) {
            int columns = p.unit.keyColumns().size();
            return keyValues(p.unit.range()).stream()
                    .filter(values -> values.size() > columns)
                    .findFirst()
                    .map(
                            values ->
                                    "plan carries "
                                            + values.size()
                                            + " key values for "
                                            + columns
                                            + " key columns");
        }
    }

    static final class LiteralIsPlain implements Rule<PlanInput> {
        private static final Pattern LITERAL =
                Pattern.compile("-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?|'([^'\\\\]|\\\\.)*'");

        @Override
        public String id() {
            return "plan.literal-is-plain";
        }

        @Override
        public Optional<String> check(PlanInput p) {
            return keyValues(p.unit.range()).stream()
                    .flatMap(List::stream)
                    .filter(value -> !LITERAL.matcher(value).matches())
                    .findFirst()
                    .map(value -> "plan carries a key value that isn't a plain literal: " + value);
        }
    }

    // isNull or isNaN of one of the key's own expressions, nothing else
    static final class EdgePredicate implements Rule<PlanInput> {
        private static final Pattern EDGE = Pattern.compile("(isNull|isNaN)\\((.+)\\)");

        @Override
        public String id() {
            return "plan.edge-predicate";
        }

        @Override
        public Optional<String> check(PlanInput p) {
            return p.unit.extraPredicate()
                    .filter(
                            predicate -> {
                                Matcher m = EDGE.matcher(predicate);
                                return !m.matches() || !p.unit.keyColumns().contains(m.group(2));
                            })
                    .map(predicate -> "plan carries an unexpected edge predicate: " + predicate);
        }
    }
}
