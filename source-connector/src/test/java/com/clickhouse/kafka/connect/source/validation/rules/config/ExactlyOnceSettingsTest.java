package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ExactlyOnceSettingsTest {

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
        assertEquals(Map.of(), ExactlyOnceSettings.errors(valid(), WORKER_3_9));
    }

    @Test
    void eosSettingsAreRequired() {
        Map<String, String> props = valid();
        props.remove("exactly.once.support");
        props.remove("transaction.boundary");
        Map<String, List<String>> errors = ExactlyOnceSettings.errors(props, WORKER_3_9);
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
                ExactlyOnceSettings.errors(props, WORKER_3_9));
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
                ExactlyOnceSettings.errors(props, WORKER_3_9));
        assertEquals(Map.of(), ExactlyOnceSettings.errors(props, "4.0.0"));
    }

    @Test
    void transformAliasesAreTrimmed() {
        Map<String, String> props = valid();
        props.put("transforms", " a , b ");
        props.put("transforms.a.type", PKG + "InsertField$Value");
        props.put("transforms.b.type", PKG + "Cast$Value");
        assertEquals(Map.of(), ExactlyOnceSettings.errors(props, WORKER_3_9));
    }

    @Test
    void everyRefusedTransformIsReported() {
        Map<String, String> props = valid();
        props.put("transforms", "a,b,c");
        props.put("transforms.a.type", PKG + "Filter");
        props.put("transforms.b.type", PKG + "InsertField$Value");
        props.put("transforms.c.type", "com.example.Custom");
        List<String> errors = ExactlyOnceSettings.errors(props, WORKER_3_9).get("transforms");
        assertEquals(2, errors.size());
        assertTrue(errors.get(0).startsWith("transform a "));
        assertTrue(errors.get(1).startsWith("transform c "));
    }

    @Test
    void eosSettingsAreCaseInsensitiveLikeConnect() {
        Map<String, String> props = valid();
        props.put("exactly.once.support", "REQUIRED");
        props.put("transaction.boundary", " Connector ");
        assertEquals(Map.of(), ExactlyOnceSettings.errors(props, WORKER_3_9));
    }
}
