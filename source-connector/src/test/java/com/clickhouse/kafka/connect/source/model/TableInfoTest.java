package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class TableInfoTest {

    private static List<String> key(String sortingKey) {
        return new TableInfo("MergeTree", "MergeTree", sortingKey, "u").sortingKeyExpressions();
    }

    @Test
    void sortingKeyExpressionsSplitAtTopLevelCommasOnly() {
        assertEquals(List.of("tenant", "toDate(ts)"), key("tenant, toDate(ts)"));
        assertEquals(List.of("`my-col`", "id"), key("`my-col`, id"));
        assertEquals(List.of("tuple(a, b)", "c"), key("tuple(a, b), c"));
        assertEquals(List.of("if(x, 'a,b', c)", "`w,e`"), key("if(x, 'a,b', c), `w,e`"));
        assertEquals(
                List.of("arrayElement([1, 2], 1)", "'it\\'s, x'"),
                key("arrayElement([1, 2], 1), 'it\\'s, x'"));
        assertEquals(List.of("id"), key("id"));
    }

    @Test
    void emptySortKeyHasNoExpressions() {
        assertEquals(List.of(), key(""));
    }
}
