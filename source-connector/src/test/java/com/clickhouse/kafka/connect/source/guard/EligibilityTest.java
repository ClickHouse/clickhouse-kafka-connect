package com.clickhouse.kafka.connect.source.guard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.IneligibleTableException;
import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.model.TableInfo;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EligibilityTest {

    private static final String TABLE = "shop.orders";
    private final FakeMetadata metadata = new FakeMetadata();

    private List<String> problems() {
        return Eligibility.problems(TABLE, metadata);
    }

    private void assertOneProblemContaining(String text) {
        List<String> problems = problems();
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains(text), problems.get(0));
    }

    @Test
    void eligibleTableHasNoProblems() {
        assertEquals(List.of(), problems());
    }

    @Test
    void missingTableIsTheOnlyProblem() {
        metadata.table = null;
        assertEquals(List.of("table shop.orders not found"), problems());
    }

    @ParameterizedTest
    @ValueSource(strings = {"MergeTree", "ReplicatedMergeTree", "SharedMergeTree"})
    void engineFamilyIsAccepted(String engine) {
        metadata.table = new TableInfo(engine, engine + " ORDER BY id", "id", "u1");
        assertEquals(List.of(), problems());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"ReplacingMergeTree", "SummingMergeTree", "Log", "Memory", "Distributed"})
    void otherEnginesAreRefused(String engine) {
        metadata.table = new TableInfo(engine, engine, "", "u1");
        assertOneProblemContaining("engine " + engine);
    }

    @Test
    void ordinaryDatabasesAreRefused() {
        metadata.databaseEngine = "Ordinary";
        assertOneProblemContaining("Ordinary");
    }

    @Test
    void messagesNameTheFix() {
        metadata.settings.put("enable_block_offset_column", "0");
        assertOneProblemContaining(
                "ALTER TABLE shop.orders MODIFY SETTING enable_block_number_column = 1,"
                        + " enable_block_offset_column = 1");
    }

    @Test
    void settingsAbsentEverywhereCountAsOff() {
        metadata.settings.clear();
        assertOneProblemContaining("MODIFY SETTING");
    }

    @Test
    void legacyPartsAreRefusedWithTheRewriteStatement() {
        metadata.legacyParts.add("all_1_2_1");
        assertOneProblemContaining("OPTIMIZE TABLE shop.orders FINAL");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "rand()",
                "rand64() % 10",
                "generateUUIDv4()",
                "now()",
                "today()",
                "randomString(8)",
                "generateSnowflakeID()",
                "generateULID()",
                "generateSnowflakeIDThreadMonotonic()",
                "hostName()",
                "serverUUID()",
                "getMacro('shard')",
                "rowNumberInBlock()",
                "rowNumberInAllBlocks()",
                "blockNumber()",
                "blockSize()",
                "queryID()",
                "uptime()",
                "currentUser()",
                "dictGet('d', 'v', id)",
                "dictGetOrDefault('d', 'v', id, 0)",
                "joinGet('j', 'v', id)"
            })
    void nonDeterministicSortKeyColumnsMissingFromSomePartsAreRefused(String expression) {
        metadata.columns.add(new Column("c", "String", "DEFAULT", expression, true));
        metadata.columnsMissingFromSomeParts.add("c");
        assertOneProblemContaining("ALTER TABLE shop.orders MATERIALIZE COLUMN c");
    }

    @Test
    void nonDeterministicDefaultsOutsideTheSortKeyAreSentAsRead() {
        metadata.columns.add(new Column("r", "UInt32", "DEFAULT", "rand()", false));
        metadata.columnsMissingFromSomeParts.add("r");
        assertEquals(List.of(), problems());
    }

    @Test
    void nonDeterministicSortKeyColumnsStoredInEveryPartAreAccepted() {
        metadata.columns.add(new Column("k", "UInt32", "DEFAULT", "rand()", true));
        assertEquals(List.of(), problems());
    }

    @Test
    void deterministicDefaultsAreAccepted() {
        metadata.columns.add(
                new Column("c", "String", "DEFAULT", "concat('x', toString(id))", false));
        metadata.columns.add(new Column("operand", "UInt8", "DEFAULT", "1", false));
        metadata.columns.add(new Column("a", "UInt64", "ALIAS", "rand()", false));
        assertEquals(List.of(), problems());
    }

    @Test
    void aggregateFunctionColumnsAreRefused() {
        metadata.columns.add(new Column("s", "AggregateFunction(sum, UInt64)", "", "", false));
        assertOneProblemContaining("column s");
    }

    @Test
    void simpleAggregateFunctionColumnsAreSentAsTheirValue() {
        metadata.columns.add(
                new Column("s", "SimpleAggregateFunction(sum, UInt64)", "", "", false));
        assertEquals(List.of(), problems());
    }

    @Test
    void unmappableColumnTypeIsRefused() {
        metadata.columns.add(new Column("ts", "Time64(3)", "", "", false));
        assertOneProblemContaining("column ts has type Time64(3)");
        assertTrue(problems().get(0).contains("Time64 is not supported yet"), problems().get(0));
    }

    @Test
    void everyUnmappableColumnIsNamed() {
        metadata.columns.add(new Column("j", "JSON", "", "", false));
        metadata.columns.add(new Column("v", "Variant(String, UInt8)", "DEFAULT", "'x'", false));
        metadata.columns.add(new Column("ok", "Map(String, UInt8)", "", "", false));
        List<String> problems = problems();
        assertEquals(2, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("column j"), problems.get(0));
        assertTrue(problems.get(1).contains("column v"), problems.get(1));
    }

    @Test
    void columnsThatAreNotSentMayHaveAnyType() {
        metadata.columns.add(new Column("m", "JSON", "MATERIALIZED", "'{}'", false));
        metadata.columns.add(new Column("a", "Dynamic", "ALIAS", "1", false));
        assertEquals(List.of(), problems());
    }

    @Test
    void unsentAggregateColumnsAreAccepted() {
        metadata.columns.add(
                new Column(
                        "s",
                        "AggregateFunction(sum, UInt64)",
                        "MATERIALIZED",
                        "sumState(1)",
                        false));
        metadata.columns.add(
                new Column(
                        "a", "AggregateFunction(uniq, String)", "ALIAS", "uniqState('x')", false));
        assertEquals(List.of(), problems());
    }

    @Test
    void everyProblemIsReported() {
        metadata.databaseEngine = "Ordinary";
        metadata.settings.clear();
        metadata.legacyParts.add("all_1_2_1");
        assertEquals(3, problems().size(), problems().toString());
    }

    @Test
    void requireEligibleThrowsIneligibleTable() {
        metadata.settings.clear();
        assertThrows(
                IneligibleTableException.class, () -> Eligibility.requireEligible(TABLE, metadata));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "__p",
                "__b",
                "__o",
                "__part",
                "__s",
                "__parts",
                "_part",
                "_partition_id",
                "_block_number",
                "_block_offset"
            })
    void columnsNamedLikeTheReadersOwnAreRefused(String name) {
        metadata.columns.add(new Column(name, "String", "", "", false));
        assertOneProblemContaining("column " + name);
    }
}
