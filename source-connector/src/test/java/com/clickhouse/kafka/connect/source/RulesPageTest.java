package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.clickhouse.QueryShaping;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.error.Stops;
import com.clickhouse.kafka.connect.source.validation.ValidatorKey;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/** docs/rules.md is generated from the catalogue and the shapers; GOLDEN_UPDATE=1 rewrites it. */
class RulesPageTest {

    private static final Validators BUILT_IN = Validators.builtIn();

    private static final String INTRO =
            "# Source connector checks\n\n"
                    + "Generated from the code by `RulesPageTest` (run it with `GOLDEN_UPDATE=1` to"
                    + " rewrite this page): every check that can refuse a table or stop a task, in"
                    + " the order it runs. Each has a stable id that appears in logs and tests.\n\n"
                    + "A refusal (`REFUSE`) lists every problem with its fix and the connector or"
                    + " task doesn't start. A stop (`STOP`) names the first problem; the task fails"
                    + " and is not retried. Every message starts with its reason code.\n";

    private static void section(
            StringBuilder out, String title, String intro, List<ValidatorKey<?>> keys) {
        out.append("\n## ").append(title).append("\n\n").append(intro).append("\n\n");
        out.append("| Id | Checks | When | Does | Reason |\n|---|---|---|---|---|\n");
        for (ValidatorKey<?> key : keys) {
            for (Rule<?> rule : BUILT_IN.get(key).rules()) {
                out.append("| `")
                        .append(rule.id())
                        .append("` | ")
                        .append(rule.describe())
                        .append(" | ")
                        .append(rule.checkpoint())
                        .append(" | ")
                        .append(rule.severity())
                        .append(" | ")
                        .append(reason(rule.reason()))
                        .append(" |\n");
            }
        }
    }

    private static String reason(ReasonCode reason) {
        return reason.isStop()
                ? "`" + reason + "` (`" + Stops.of(reason, "").getClass().getSimpleName() + "`)"
                : "`" + reason + "`";
    }

    static String page() {
        StringBuilder out = new StringBuilder(INTRO);
        section(
                out,
                "Settings",
                "Checked by `validate()`, where each problem shows against its setting, and again"
                        + " at start: the Kafka Connect settings, then each transform.",
                List.of(ValidatorKey.CONFIG, ValidatorKey.TRANSFORM));
        section(
                out,
                "Table",
                "Checked at connector and task start on one snapshot of the table's metadata. A"
                        + " missing table is the only problem reported.",
                List.of(ValidatorKey.TABLE));
        section(
                out,
                "Column",
                "Checked at start for each column; a column reports its first problem.",
                List.of(ValidatorKey.COLUMN));
        section(
                out,
                "Planning",
                "Checked when the connector freezes each plan in the task configs, and on each task"
                        + " config: every problem is listed and the connector doesn't start its"
                        + " tasks.",
                List.of(ValidatorKey.PLAN, ValidatorKey.TASK_CONFIG));
        section(
                out,
                "Plan input",
                "Checked before each read, on the values the stored plan brings from the offsets"
                        + " topic: only the table's own sort key, plain literals and fixed forms"
                        + " reach the SQL.",
                List.of(ValidatorKey.QUERY_INPUT));
        section(
                out,
                "Read result",
                "Checked while each result streams in: its columns, each part name it returns,"
                        + " then every row.",
                List.of(ValidatorKey.RESULT, ValidatorKey.PART_NAME, ValidatorKey.ROW));
        section(
                out,
                "While running",
                "Checked by each task at the start of a poll, at most once every"
                        + " `max(poll.interval.ms, 5 s)`: what changed in the table since the task"
                        + " started. The first problem stops the task.",
                List.of(ValidatorKey.RUNTIME));
        section(
                out,
                "Key slices",
                "Checked by a task before it reads each key slice of a huge new block: the part it"
                        + " reads the slice from. The first problem stops the task.",
                List.of(ValidatorKey.SLICE_PART));
        section(
                out,
                "Fresh start",
                "Checked when the connector starts, with the total-loss tripwire on"
                        + " (`tripwire.kafka.bootstrap.servers`): the end of the topic and of its"
                        + " control topic are read back before the offsets.",
                List.of(ValidatorKey.FRESH_START));
        out.append("\n## Query shapers\n\n")
                .append(
                        "Not checks with a verdict: rewrites that make the server fail a read"
                                + " rather than answer it inexactly.\n\n")
                .append("| Id | Does |\n|---|---|\n");
        for (List<String> shaper : QueryShaping.shapers()) {
            out.append("| `")
                    .append(shaper.get(0))
                    .append("` | ")
                    .append(shaper.get(1))
                    .append(" |\n");
        }
        out.append("\n## Query settings\n\n")
                .append(
                        "Every read carries these, so a user profile can't shorten a result, and is"
                                + " sent with `wait_end_of_query = 1`, so an error part-way through"
                                + " comes back coded:\n\n```sql\n")
                .append(QueryShaping.completeResults())
                .append("\n```\n");
        return out.toString();
    }

    @Test
    void thePageListsEveryCheckInTheOrderItRuns() {
        Golden.assertFileMatches(Path.of("docs/rules.md"), page());
    }
}
