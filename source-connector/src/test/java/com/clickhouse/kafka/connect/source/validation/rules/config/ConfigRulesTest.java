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
        return props;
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
}
