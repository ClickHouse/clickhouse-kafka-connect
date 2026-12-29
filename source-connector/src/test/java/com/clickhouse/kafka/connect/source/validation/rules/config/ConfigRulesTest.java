package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConfigRulesTest {

    private static Map<String, List<String>> errors(Map<String, String> props, String version) {
        return Enforcer.forConfig(
                new Checkpoints(Validators.builtIn()).settings(props, version),
                ConfigRules::settingOf);
    }

    private static final String WORKER_3_9 = "3.9.1";
    private static final String PKG = "org.apache.kafka.connect.transforms.";

    private static Map<String, String> valid() {
        Map<String, String> props = new HashMap<>();
        props.put("exactly.once.support", "required");
        props.put("transaction.boundary", "connector");
        props.put("errors.retry.timeout", "-1");
        props.put(VALUE_CONVERTER, JSON);
        return props;
    }

    private static final String VALUE_CONVERTER = "value.converter";
    private static final String JSON = "org.apache.kafka.connect.json.JsonConverter";
    private static final List<String> SUPPORTED =
            List.of(
                    JSON,
                    "io.confluent.connect.json.JsonSchemaConverter",
                    "io.confluent.connect.avro.AvroConverter",
                    "io.confluent.connect.protobuf.ProtobufConverter");

    private static final String KEY_CONVERTER = "key.converter";
    private static final String KEY_COLUMNS = "record.key.columns";

    @Test
    void keyColumnsNeedTheConnectorsOwnKeyConverter() {
        Map<String, String> props = valid();
        props.put(KEY_COLUMNS, " id , tenant ");
        assertEquals(
                Map.of(
                        KEY_CONVERTER,
                        List.of(
                                "set key.converter on the connector, so the connector can check"
                                        + " every key column can be sent exactly")),
                errors(props, WORKER_3_9));
        props.put(KEY_CONVERTER, "Avro");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    @Test
    void otherKeyConvertersAreRefusedWithKeyColumns() {
        Map<String, String> props = valid();
        props.put(KEY_COLUMNS, "id");
        props.put(KEY_CONVERTER, "org.apache.kafka.connect.storage.StringConverter");
        List<String> errors = errors(props, WORKER_3_9).get(KEY_CONVERTER);
        assertEquals(1, errors == null ? 0 : errors.size(), String.valueOf(errors));
        assertTrue(errors.get(0).contains(SUPPORTED.get(0)), errors.get(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " , "})
    void withoutKeyColumnsAnyKeyConverterWritesTheNullKey(String keyColumns) {
        Map<String, String> props = valid();
        props.put(KEY_COLUMNS, keyColumns);
        props.put(KEY_CONVERTER, "org.apache.kafka.connect.storage.StringConverter");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
        props.remove(KEY_COLUMNS);
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    // the worker's default converter isn't visible to the connector
    @ParameterizedTest
    @ValueSource(strings = {"", " "})
    void theConnectorMustSetItsOwnValueConverter(String blank) {
        Map<String, String> props = valid();
        props.remove(VALUE_CONVERTER);
        Map<String, List<String>> expected =
                Map.of(
                        VALUE_CONVERTER,
                        List.of(
                                "set value.converter on the connector, so the connector can check"
                                        + " every column can be sent exactly"));
        assertEquals(expected, errors(props, WORKER_3_9));
        props.put(VALUE_CONVERTER, blank);
        assertEquals(expected, errors(props, WORKER_3_9));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "org.apache.kafka.connect.json.JsonConverter",
                " io.confluent.connect.avro.AvroConverter ",
                "JsonConverter",
                "Json",
                "AvroConverter",
                "Avro",
                "ProtobufConverter",
                "Protobuf",
                "JsonSchemaConverter",
                "JsonSchema"
            })
    void valueConvertersAreNamedByClassOrByConnectsAliases(String converter) {
        Map<String, String> props = valid();
        props.put(VALUE_CONVERTER, converter);
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "org.apache.kafka.connect.storage.StringConverter",
                "StringConverter",
                "com.acme.JsonConverter",
                "json"
            })
    void otherValueConvertersAreRefused(String converter) {
        Map<String, String> props = valid();
        props.put(VALUE_CONVERTER, converter);
        List<String> errors = errors(props, WORKER_3_9).get(VALUE_CONVERTER);
        assertEquals(1, errors == null ? 0 : errors.size(), String.valueOf(errors));
        assertTrue(errors.get(0).contains(converter.trim()), errors.get(0));
        for (String supported : SUPPORTED) {
            assertTrue(errors.get(0).contains(supported), errors.get(0));
        }
    }

    @Test
    void validEosSettingsPass() {
        assertEquals(Map.of(), errors(valid(), WORKER_3_9));
    }

    @Test
    void eosSettingsAreRequired() {
        Map<String, String> props = valid();
        props.remove("exactly.once.support");
        props.remove("transaction.boundary");
        Map<String, List<String>> errors = errors(props, WORKER_3_9);
        assertEquals(
                List.of(
                        "exactly.once.support must be \"required\": this connector only runs exactly-once"),
                errors.get("exactly.once.support"));
        assertEquals(
                List.of(
                        "transaction.boundary must be \"connector\": the connector commits after each whole unit"),
                errors.get("transaction.boundary"));
    }

    @Test
    void errorsToleranceAllIsRefused() {
        Map<String, String> props = valid();
        props.put("errors.tolerance", "all");
        assertEquals(
                Map.of(
                        "errors.tolerance",
                        List.of(
                                "errors.tolerance=all can drop records silently and is not allowed")),
                errors(props, WORKER_3_9));
    }

    @Test
    void retryTimeoutMustBeMinusOneBelow4() {
        Map<String, String> props = valid();
        props.remove("errors.retry.timeout");
        assertEquals(
                Map.of(
                        "errors.retry.timeout",
                        List.of(
                                "on Kafka Connect below 4.0, set errors.retry.timeout=-1 (KAFKA-18073)")),
                errors(props, WORKER_3_9));
        assertEquals(Map.of(), errors(props, "4.0.0"));
    }

    @Test
    void transformAliasesAreTrimmed() {
        Map<String, String> props = valid();
        props.put("transforms", " a , b ");
        props.put("transforms.a.type", PKG + "InsertField$Value");
        props.put("transforms.b.type", PKG + "MaskField$Value");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    // they change the schema the value converter writes after the connector checked it
    @ParameterizedTest
    @ValueSource(strings = {"Cast$Key", "Cast$Value", "Flatten$Key", "Flatten$Value"})
    void transformsThatChangeTheSchemaAreRefused(String transform) {
        Map<String, String> props = valid();
        props.put("transforms", "a");
        props.put("transforms.a.type", PKG + transform);
        List<String> errors = errors(props, WORKER_3_9).get("transforms");
        assertEquals(1, errors == null ? 0 : errors.size(), String.valueOf(errors));
        assertTrue(errors.get(0).startsWith("transform a "), errors.get(0));
    }

    @Test
    void everyRefusedTransformIsReported() {
        Map<String, String> props = valid();
        props.put("transforms", "a,b,c");
        props.put("transforms.a.type", PKG + "Filter");
        props.put("transforms.b.type", PKG + "InsertField$Value");
        props.put("transforms.c.type", "com.example.Custom");
        List<String> errors = errors(props, WORKER_3_9).get("transforms");
        assertEquals(2, errors.size());
        assertTrue(errors.get(0).startsWith("transform a "));
        assertTrue(errors.get(1).startsWith("transform c "));
    }

    @Test
    void eosSettingsAreCaseInsensitiveLikeConnect() {
        Map<String, String> props = valid();
        props.put("exactly.once.support", "REQUIRED");
        props.put("transaction.boundary", " Connector ");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    // the control record (a STRING value, no key) goes through the transforms too
    @Test
    void incrementalModeRefusesEveryTransform() {
        Map<String, String> props = valid();
        props.put("mode", "incremental");
        props.put("transforms", "a");
        props.put("transforms.a.type", PKG + "InsertField$Value");
        List<String> errors = errors(props, WORKER_3_9).get("transforms");
        assertEquals(1, errors == null ? 0 : errors.size(), String.valueOf(errors));
        assertTrue(errors.get(0).contains("snapshot_then_incremental"), errors.get(0));
        props.put("mode", "snapshot_then_incremental");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
        props.put("mode", "incremental");
        props.remove("transforms");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    @Test
    void tlsSettingsNeedAnHttpsUrl() {
        Map<String, String> props = valid();
        props.put("clickhouse.url", "http://ch.example.com:8123");
        props.put("clickhouse.ssl", "true");
        List<String> errors = errors(props, WORKER_3_9).get("clickhouse.url");
        assertEquals(1, errors == null ? 0 : errors.size(), String.valueOf(errors));
        assertTrue(errors.get(0).contains("https://"), errors.get(0));
        props.remove("clickhouse.ssl");
        props.put("clickhouse.ssl.truststore.location", "/etc/ch/trust.p12");
        assertEquals(1, errors(props, WORKER_3_9).get("clickhouse.url").size());
        props.put("clickhouse.url", "https://ch.example.com:8443");
        props.put("clickhouse.ssl", "true");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }

    @Test
    void plainHttpWithoutTlsSettingsPasses() {
        Map<String, String> props = valid();
        props.put("clickhouse.url", "http://ch.example.com:8123");
        props.put("clickhouse.ssl", "false");
        assertEquals(Map.of(), errors(props, WORKER_3_9));
    }
}
