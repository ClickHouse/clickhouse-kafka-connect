package com.clickhouse.kafka.connect.source.convert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clickhouse.kafka.connect.source.config.BigIntMode;
import com.clickhouse.kafka.connect.source.config.MapMode;
import com.clickhouse.kafka.connect.source.config.TypeLabels;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.connect.data.Schema;
import org.junit.jupiter.api.Test;

class ConverterChainTest {

    private static final BuiltInConverters BUILT_IN =
            new BuiltInConverters(TypeLabels.CLICKHOUSE, BigIntMode.DECIMAL, MapMode.STRICT);

    // takes FixedString only, as bytes
    private static final ColumnConverter BYTES =
            new ColumnConverter() {
                @Override
                public String id() {
                    return "test.fixedstring-bytes";
                }

                @Override
                public Optional<String> refusal(String type) {
                    return type.startsWith("FixedString")
                            ? Optional.empty()
                            : Optional.of("only FixedString");
                }

                @Override
                public ColumnType forColumn(String column, String type) {
                    return ColumnType.of(
                            column,
                            Schema.BYTES_SCHEMA,
                            v -> ((String) v).getBytes(StandardCharsets.ISO_8859_1));
                }
            };

    private static final ConverterChain CHAIN = ConverterChain.of(List.of(BYTES), BUILT_IN);

    @Test
    void aUserConverterTakesItsTypesBeforeTheBuiltIns() {
        assertEquals(Schema.Type.BYTES, CHAIN.forColumn("c", "FixedString(4)").schema().type());
        assertEquals(Schema.Type.STRING, CHAIN.forColumn("c", "String").schema().type());
    }

    @Test
    void aTypeNoConverterTakesIsRefusedWithTheBuiltInReason() {
        assertEquals(Optional.of("JSON is not supported yet"), CHAIN.refusal("JSON"));
        assertEquals(Optional.empty(), CHAIN.refusal("FixedString(4)"));
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> CHAIN.forColumn("doc", "JSON"));
        assertEquals("column doc has type JSON: JSON is not supported yet", e.getMessage());
    }

    @Test
    void refusalsDontDependOnTheModes() {
        BuiltInConverters debezium =
                new BuiltInConverters(TypeLabels.DEBEZIUM, BigIntMode.STRING, MapMode.ENTRIES);
        for (String type : List.of("Map(String, Map(String, Int32))", "Array(Point)", "Time")) {
            assertEquals(BUILT_IN.refusal(type), debezium.refusal(type), type);
            assertEquals(BUILT_IN.refusal(type), BuiltInConverters.refusalOf(type), type);
        }
    }
}
