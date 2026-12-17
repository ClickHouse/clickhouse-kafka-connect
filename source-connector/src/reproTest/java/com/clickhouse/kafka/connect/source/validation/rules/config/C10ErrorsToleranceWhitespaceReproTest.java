package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * C10: {@code config.errors-tolerance} compares the raw {@code errors.tolerance} string, while
 * Kafka Connect 3.9 trims it ({@code ConfigDef.parseType}, STRING) and runs {@code " all"} as
 * {@code ToleranceType.ALL}, which drops records and commits past them.
 *
 * <p>Scenario: an otherwise valid exactly-once configuration with {@code errors.tolerance} set to
 * {@code all} with surrounding whitespace, as a standalone worker's {@code .properties} file keeps
 * it. {@code validate()} and {@code start()} see the raw string, so the refusal must fire for it.
 *
 * <p>Fails until C10 is fixed.
 */
class C10ErrorsToleranceWhitespaceReproTest {

    private static final String ERRORS_TOLERANCE = "errors.tolerance";
    private static final String WORKER_3_9 = "3.9.1";

    private static Map<String, String> valid() {
        Map<String, String> props = new HashMap<>();
        props.put("exactly.once.support", "required");
        props.put("transaction.boundary", "connector");
        props.put("errors.retry.timeout", "-1");
        props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        return props;
    }

    private static Map<String, List<String>> errors(Map<String, String> props) {
        return Enforcer.forConfig(
                new Checkpoints(Validators.builtIn()).settings(props, WORKER_3_9),
                ConfigRules::settingOf);
    }

    @ParameterizedTest
    @ValueSource(strings = {" all", "all ", "\tall\t", " all \n"})
    void toleranceAllWithWhitespaceIsRefused(String tolerance) {
        Map<String, String> props = valid();
        props.put(ERRORS_TOLERANCE, tolerance);
        Map<String, List<String>> errors = errors(props);
        assertTrue(
                errors.containsKey(ERRORS_TOLERANCE),
                "C10: errors.tolerance=\""
                        + tolerance
                        + "\" runs as `all` on Connect 3.9 (it trims STRING settings) but the"
                        + " connector accepted it; errors found: "
                        + errors);
    }
}
