package com.clickhouse.kafka.connect.source.validation.rules.config;

import static org.junit.jupiter.api.Assertions.assertFalse;

import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Enforcer;
import com.clickhouse.kafka.connect.source.validation.Validators;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * C26: the {@code ValueToKey} transform copies value columns into the record key, but the key
 * converter is only required and checked for {@code record.key.columns}, so the key is written by a
 * converter no rule looked at (JSON writes a Float64 NaN in the key as the string "NaN").
 *
 * <p>Scenario: {@code mode=snapshot_then_incremental} (the default), no {@code record.key.columns},
 * {@code transforms=vk} with {@code ValueToKey fields=price}, and either no {@code key.converter}
 * on the connector (the worker default) or one the connector can't check. The settings must be
 * refused, either on {@code key.converter} or on {@code transforms}.
 *
 * <p>Fails until C26 is fixed.
 */
class C26ValueToKeyUncheckedKeyReproTest {

    private static final String WORKER_3_9 = "3.9.1";
    private static final String VALUE_TO_KEY = "org.apache.kafka.connect.transforms.ValueToKey";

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
    @ValueSource(strings = {"", "org.apache.kafka.connect.storage.StringConverter"})
    void aKeyBuiltFromValueColumnsNeedsACheckedKeyConverter(String keyConverter) {
        Map<String, String> props = valid();
        props.put("transforms", "vk");
        props.put("transforms.vk.type", VALUE_TO_KEY);
        props.put("transforms.vk.fields", "price");
        if (!keyConverter.isEmpty()) {
            props.put("key.converter", keyConverter);
        }
        Map<String, List<String>> errors = errors(props);
        assertFalse(
                errors.isEmpty(),
                "C26: ValueToKey(fields=price) puts value columns in the key, but the settings"
                        + " were accepted with key.converter=\""
                        + keyConverter
                        + "\", which no rule checks against the key's columns");
    }
}
