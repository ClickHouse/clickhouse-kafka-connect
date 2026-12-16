package com.clickhouse.kafka.connect.source.model;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class KeyColumnTypeTest {

    @Test
    void plainTypesCanBeCutOn() {
        for (String type :
                new String[] {
                    "UInt64",
                    "Int8",
                    "Decimal(18, 4)",
                    "String",
                    "LowCardinality(String)",
                    "Date",
                    "Date32",
                    "DateTime",
                    "DateTime('UTC')",
                    "DateTime64(3, 'UTC')",
                    "UUID",
                    "Enum8('a' = 1)",
                    "IPv4",
                    "IPv6",
                    "Bool"
                }) {
            assertTrue(KeyColumnType.of(type).cuttable(), type);
            assertFalse(KeyColumnType.of(type).hasEdgeValues(), type);
        }
    }

    @Test
    void nullableAndFloatTypesHaveEdgeValues() {
        assertTrue(KeyColumnType.of("Nullable(Int32)").nullable());
        assertTrue(KeyColumnType.of("LowCardinality(Nullable(String))").nullable());
        assertTrue(KeyColumnType.of("Float64").floating());
        assertTrue(KeyColumnType.of("Nullable(Float32)").floating());
        assertTrue(KeyColumnType.of("Nullable(Float32)").hasEdgeValues());
        assertTrue(KeyColumnType.of("Nullable(Int32)").cuttable());
    }

    @Test
    void compositeTypesAndFixedStringCantBeCutOn() {
        // FixedString: toString keeps the padding NUL bytes, which can't sit in a literal
        for (String type :
                new String[] {
                    "Array(UInt8)", "Tuple(UInt8, String)", "Map(String, UInt8)", "FixedString(3)"
                }) {
            assertFalse(KeyColumnType.of(type).cuttable(), type);
        }
    }
}
