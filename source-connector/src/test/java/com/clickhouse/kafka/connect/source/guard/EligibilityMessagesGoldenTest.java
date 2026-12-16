package com.clickhouse.kafka.connect.source.guard;

import com.clickhouse.kafka.connect.source.Golden;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** Every table refusal message, exactly: moving the checks into rules must not change them. */
class EligibilityMessagesGoldenTest {

    private static final String TABLE = "shop.orders";

    private static String problems(String name, Consumer<FakeMetadata> setUp) {
        FakeMetadata metadata = new FakeMetadata();
        setUp.accept(metadata);
        return "-- "
                + name
                + "\n"
                + String.join("\n", Eligibility.problems(TABLE, metadata))
                + "\n";
    }

    @Test
    void refusalMessagesAreUnchanged() {
        StringBuilder out = new StringBuilder();
        out.append(problems("eligible", m -> {}));
        out.append(problems("missing table", m -> m.table = null));
        out.append(problems("engine", m -> m.table = new TableInfo("Log", "Log", "", "u1")));
        out.append(problems("ordinary database", m -> m.databaseEngine = "Ordinary"));
        out.append(problems("block settings off", m -> m.settings.clear()));
        out.append(
                problems(
                        "legacy parts",
                        m -> {
                            m.legacyParts.add("all_1_2_1");
                            m.legacyParts.add("all_3_4_1");
                        }));
        out.append(
                problems(
                        "reserved name",
                        m -> m.columns.add(new Column("__part", "String", "", "", false))));
        out.append(
                problems(
                        "aggregate state",
                        m ->
                                m.columns.add(
                                        new Column(
                                                "s",
                                                "AggregateFunction(sum, UInt64)",
                                                "",
                                                "",
                                                false))));
        out.append(
                problems(
                        "unmappable type",
                        m -> m.columns.add(new Column("j", "JSON", "", "", false))));
        out.append(
                problems(
                        "non-deterministic sort key",
                        m -> {
                            m.columns.add(new Column("k", "UInt32", "DEFAULT", "rand()", true));
                            m.columnsMissingFromSomeParts.add("k");
                        }));
        out.append(
                problems(
                        "every problem at once",
                        m -> {
                            m.databaseEngine = "Ordinary";
                            m.settings.clear();
                            m.legacyParts.add("all_1_2_1");
                            m.columns.add(new Column("__p", "JSON", "", "", false));
                        }));
        Golden.assertMatches("eligibility-messages.txt", out.toString());
    }
}
