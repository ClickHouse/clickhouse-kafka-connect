package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TransformAllowlistTest {

    private static Optional<String> refusal(String alias, Map<String, String> props) {
        return ConfigRules.transform()
                .firstViolation(new Transform(alias, props))
                .map(Violation::message);
    }

    private static final String PKG = "org.apache.kafka.connect.transforms.";

    private static Optional<String> check(String type, Map<String, String> extra) {
        Map<String, String> props = new HashMap<>(extra);
        props.put("transforms.t.type", type);
        return refusal("t", props);
    }

    private static Optional<String> check(String type) {
        return check(type, Map.of());
    }

    @Test
    void keyAndValueVariantsAreBothAllowed() {
        assertEquals(Optional.empty(), check(PKG + "InsertField$Key"));
        assertEquals(Optional.empty(), check(PKG + "InsertField$Value"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"Filter", "DropHeaders"})
    void droppingTransformsAreRefused(String name) {
        assertEquals(
                Optional.of(
                        "transform t ("
                                + PKG
                                + name
                                + ") is not allowed: it can drop or reorder records, or change the"
                                + " types the converter writes"),
                check(PKG + name));
    }

    @Test
    void customTransformsAreRefused() {
        assertTrue(check("com.example.MyTransform").isPresent());
    }

    @Test
    void matchingIsByFullClassName() {
        assertTrue(check("InsertField$Value").isPresent());
    }

    @Test
    void missingTypeIsRefused() {
        assertTrue(refusal("t", Map.of()).isPresent());
    }

    @Test
    void headerTransformsMayNotWriteIdentityHeaders() {
        String identity = "transform t may not write the ch.* identity headers";
        assertEquals(
                Optional.of(identity),
                check(PKG + "InsertHeader", Map.of("transforms.t.header", "ch.id")));
        assertEquals(
                Optional.empty(),
                check(PKG + "InsertHeader", Map.of("transforms.t.header", "source")));
        assertEquals(
                Optional.of(identity),
                check(PKG + "HeaderFrom$Value", Map.of("transforms.t.headers", "a, ch.op")));
    }
}
