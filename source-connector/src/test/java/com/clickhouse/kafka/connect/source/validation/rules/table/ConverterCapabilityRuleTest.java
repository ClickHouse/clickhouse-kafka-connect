package com.clickhouse.kafka.connect.source.validation.rules.table;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.model.Column;
import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConverterCapabilityRuleTest {

    private static final String JSON = "org.apache.kafka.connect.json.JsonConverter";
    private static final String JSON_SCHEMA = "io.confluent.connect.json.JsonSchemaConverter";
    private static final String AVRO = "io.confluent.connect.avro.AvroConverter";
    private static final String PROTOBUF = "io.confluent.connect.protobuf.ProtobufConverter";

    private final FakeMetadata metadata = new FakeMetadata();
    private final Map<String, String> settings = new HashMap<>();

    ConverterCapabilityRuleTest() {
        metadata.columns.clear();
        metadata.columns.add(new Column("id", "Int32", "", "", true));
    }

    private void column(String name, String type) {
        metadata.columns.add(new Column(name, type, "", "", false));
    }

    private void converter(String className, String... converterSettings) {
        settings.put("value.converter", className);
        for (int i = 0; i < converterSettings.length; i += 2) {
            settings.put("value.converter." + converterSettings[i], converterSettings[i + 1]);
        }
    }

    private List<Violation> violations() {
        return new Checkpoints(Validators.builtIn())
                .table(metadata.snapshot(), RecordFormats.of(settings))
                .violations();
    }

    private List<String> problems() {
        return violations().stream().map(Violation::message).collect(Collectors.toList());
    }

    private void assertRefused(String column, String fix) {
        List<Violation> violations = violations();
        assertEquals(1, violations.size(), violations.toString());
        assertEquals("column.converter-capability", violations.get(0).ruleId());
        String message = violations.get(0).message();
        assertTrue(message.startsWith("column " + column + " "), message);
        assertTrue(message.contains(fix), message);
    }

    @Test
    void avroRefusesASecondTypeOfMapWithKeysThatArentTextAndNamesTheFirst() {
        converter(AVRO);
        column("m_i", "Map(Int32, String)");
        column("m_s", "Map(String, Int32)");
        column("m_d", "Map(Date, String)");
        assertRefused("m_d", "column m_i holds another; set map.mode=entries");
    }

    @Test
    void avroTakesMapsWithKeysThatArentTextOfOneType() {
        converter(AVRO);
        column("m_i", "Map(Int32, String)");
        column("m_s", "Map(String, Int32)");
        column("m_j", "Map(Int32, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void avroTellsMapsApartByTheirValuesToo() {
        converter(AVRO);
        column("m_i", "Map(Int32, String)");
        column("m_n", "Map(Int32, Int64)");
        assertRefused("m_n", "column m_i holds another");
    }

    @Test
    void asEntriesAvroTakesMapsOfEveryKeyType() {
        converter(AVRO);
        settings.put("map.mode", "entries");
        column("m_i", "Map(Int32, String)");
        column("m_d", "Map(Date, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void theOtherConvertersTakeMapsOfEveryKeyType() {
        converter(JSON_SCHEMA);
        column("m_i", "Map(Int32, String)");
        column("m_d", "Map(Date, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void anAvroKeyIsCheckedOnItsOwnColumnsOnly() {
        converter(JSON_SCHEMA);
        keyConverter(AVRO);
        settings.put("record.key.columns", "id,m_d");
        column("m_i", "Map(Int32, String)");
        column("m_d", "Map(Date, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void withoutItsOwnValueConverterTheColumnsAreLeftToTheSettingsRule() {
        column("f", "Float64");
        column("a", "Array(Array(Int32))");
        assertEquals(List.of(), problems());
    }

    @Test
    void anUnknownValueConverterIsLeftToTheSettingsRule() {
        converter("com.acme.connect.CustomConverter");
        column("f", "Float64");
        assertEquals(List.of(), problems());
    }

    @ParameterizedTest
    @ValueSource(strings = {"JsonConverter", "Json", " Json "})
    void aConverterNamedByConnectsAliasIsChecked(String alias) {
        converter(alias);
        column("f", "Float64");
        assertRefused("f", "use the Avro or Protobuf converter");
    }

    @ParameterizedTest
    @ValueSource(strings = {"ProtobufConverter", "Protobuf"})
    void protobufNamedByItsAliasIsChecked(String alias) {
        converter(alias);
        column("a", "Array(Array(Int32))");
        assertRefused("a", "use the Avro converter");
    }

    private void keyConverter(String className, String... converterSettings) {
        settings.put("key.converter", className);
        for (int i = 0; i < converterSettings.length; i += 2) {
            settings.put("key.converter." + converterSettings[i], converterSettings[i + 1]);
        }
    }

    @Test
    void keyColumnsAreCheckedWithTheKeyConverter() {
        converter(AVRO);
        keyConverter("Json");
        settings.put("record.key.columns", "id,f");
        column("f", "Float64");
        column("g", "Float64");
        assertRefused("f", "use the Avro or Protobuf converter");
        assertTrue(problems().get(0).contains("in the key"), problems().toString());
    }

    @Test
    void theKeyConvertersOwnSettingsAreNamedInTheFix() {
        converter(AVRO);
        keyConverter(JSON, "schemas.enable", "false");
        settings.put("record.key.columns", "d");
        column("d", "Decimal(10, 2)");
        assertRefused("d", "key.converter.schemas.enable=true");
    }

    @Test
    void aKeyColumnIsCheckedWithBothConverters() {
        converter(JSON);
        keyConverter(AVRO);
        settings.put("record.key.columns", "f");
        column("f", "Float64");
        assertRefused("f", "use the Avro or Protobuf converter");
    }

    private static final String RENAME = "rename the column, or use the JSON converter";

    @ParameterizedTest
    @ValueSource(strings = {"my col", "nst.a", "1c", "é"})
    void avroAndProtobufRefuseAColumnNameThatIsntAnIdentifier(String name) {
        converter(AVRO);
        column(name, "Int32");
        assertRefused(name, RENAME);
        converter(PROTOBUF, "optional.for.nullables", "true");
        assertRefused(name, RENAME);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "Tuple(`x y` Int32, b String)",
                "Array(Tuple(a Int32, `b-c` String))",
                "Map(String, Tuple(a Int32, `1b` String))"
            })
    void avroAndProtobufRefuseATupleElementNameThatIsntAnIdentifier(String type) {
        converter(AVRO);
        column("t", type);
        assertRefused("t", "rename the Tuple element");
        converter(PROTOBUF, "optional.for.nullables", "true");
        assertRefused("t", "rename the Tuple element");
    }

    @ParameterizedTest
    @ValueSource(strings = {JSON, JSON_SCHEMA})
    void theJsonConvertersTakeAnyName(String className) {
        converter(className);
        column("my col", "Int32");
        column("t", "Tuple(`x y` Int32, b String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void avroAndProtobufTakeIdentifiers() {
        converter(AVRO);
        column("_my_col1", "Tuple(Int32, b_2 String)");
        column("n", "Nested(a Int32, b String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void aKeyColumnsNameIsCheckedWithTheKeyConverter() {
        converter(JSON);
        keyConverter(AVRO);
        settings.put("record.key.columns", "my col");
        column("my col", "Int32");
        assertRefused("my col", RENAME);
    }

    @Test
    void avroSendsEveryType() {
        converter(AVRO);
        column("f", "Float32");
        column("d", "Nullable(Decimal(10, 2))");
        column("u", "UInt256");
        column("aa", "Array(Array(Nullable(Int32)))");
        column("m", "Map(Int32, Array(Nullable(String)))");
        column("p", "MultiPolygon");
        assertEquals(List.of(), problems());
    }

    @ParameterizedTest
    @ValueSource(strings = {JSON, JSON_SCHEMA})
    void jsonConvertersRefuseFloats(String className) {
        converter(className);
        column("f", "Float32");
        assertRefused("f", "use the Avro or Protobuf converter");
    }

    @Test
    void jsonConvertersRefuseFloatsInsideOtherTypes() {
        converter(JSON);
        column("p", "Ring");
        assertRefused("p", "NaN");
    }

    @Test
    void jsonWithSchemasSendsDecimalsAndMapsWithAnyKey() {
        converter(JSON, "schemas.enable", "true");
        column("d", "Decimal(38, 10)");
        column("u", "UInt64");
        column("m", "Map(Int32, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void jsonWithoutSchemasRefusesDecimals() {
        converter(JSON, "schemas.enable", "false");
        column("d", "Nullable(Decimal(10, 2))");
        assertRefused("d", "value.converter.schemas.enable=true");
    }

    @Test
    void jsonWithoutSchemasSendsBigIntegersAsText() {
        converter(JSON, "schemas.enable", "FALSE");
        column("u", "UInt64");
        assertRefused("u", "bigint.mode=string");
        settings.put("bigint.mode", "string");
        assertEquals(List.of(), problems());
    }

    @Test
    void jsonWithoutSchemasSendsMapsWithOtherThanTextKeysAsEntries() {
        converter(JSON, "schemas.enable", "false");
        column("s", "Map(String, Int32)");
        column("u", "Map(UUID, Int32)");
        column("i", "Map(Int32, String)");
        assertRefused("i", "map.mode=entries");
        settings.put("map.mode", "entries");
        assertEquals(List.of(), problems());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Array(Array(Int32))", "Polygon", "MultiLineString", "MultiPolygon"})
    void protobufRefusesNestedArrays(String type) {
        converter(PROTOBUF, "optional.for.nullables", "true");
        column("a", type);
        assertRefused("a", "use the Avro converter");
    }

    @Test
    void protobufRefusesNullArrayElements() {
        converter(PROTOBUF, "optional.for.nullables", "true");
        column("a", "Array(Nullable(Int32))");
        assertRefused("a", "use the Avro converter");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"Nullable(Int32)", "Nullable(String)", "Tuple(a Nullable(Int32), b String)"})
    void protobufSendsNullScalarsOnlyAsOptionalFields(String type) {
        converter(PROTOBUF);
        column("n", type);
        assertRefused("n", "value.converter.optional.for.nullables=true");
        converter(PROTOBUF, "optional.for.nullables", "true");
        assertEquals(List.of(), problems());
    }

    @Test
    void protobufSendsNullDecimalsDatesAndTimestampsAsMessages() {
        converter(PROTOBUF);
        column("d", "Nullable(Decimal(10, 2))");
        column("dt", "Nullable(Date)");
        column("ts", "Nullable(DateTime64(3))");
        assertEquals(List.of(), problems());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Map(String, Array(Int32))", "Map(String, Nullable(Int32))"})
    void protobufSendsMapsWithArrayOrNullValuesAsEntries(String type) {
        converter(PROTOBUF, "optional.for.nullables", "true");
        column("m", type);
        assertRefused("m", "map.mode=entries");
        settings.put("map.mode", "entries");
        assertEquals(List.of(), problems());
    }

    @Test
    void protobufSendsTheOtherTypes() {
        converter(PROTOBUF);
        column("i8", "Int8");
        column("f", "Float64");
        column("u", "UInt256");
        column("r", "Ring");
        column("m", "Map(String, Tuple(a Int32, b String))");
        column("k", "Map(Date, String)");
        assertEquals(List.of(), problems());
    }

    @Test
    void columnsThatAreNotSentAreNotChecked() {
        converter(JSON);
        metadata.columns.add(new Column("f", "Float64", "MATERIALIZED", "1", false));
        assertEquals(List.of(), problems());
    }

    @Test
    void aTypeTheConnectorCantSendIsReportedOnce() {
        converter(JSON);
        column("t", "Time64(3)");
        List<String> problems = problems();
        assertEquals(1, problems.size(), problems.toString());
        assertTrue(problems.get(0).contains("Time64"), problems.get(0));
    }
}
