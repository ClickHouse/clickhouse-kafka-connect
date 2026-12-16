package com.clickhouse.kafka.connect.source.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.RowCheck;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Every built-in rule is registered once, under a unique id, where its checks may run. */
class CatalogueTest {

    private static final Validators BUILT_IN = Validators.builtIn();

    private static List<Rule<?>> allRules() {
        return BUILT_IN.keys().stream()
                .flatMap(key -> BUILT_IN.get(key).rules().stream())
                .collect(Collectors.toList());
    }

    @Test
    void validatorsRunInCatalogueOrder() {
        assertEquals(
                List.of(
                        "config",
                        "transform",
                        "table",
                        "column",
                        "query-input",
                        "result",
                        "part-name",
                        "row"),
                BUILT_IN.keys().stream().map(ValidatorKey::name).collect(Collectors.toList()));
    }

    @Test
    void everyRuleIdIsUniqueAcrossTheCatalogue() {
        Set<String> ids = new HashSet<>();
        for (Rule<?> rule : allRules()) {
            assertTrue(ids.add(rule.id()), rule.id() + " is registered twice");
        }
    }

    @Test
    void idsAreStageDotCondition() {
        for (Rule<?> rule : allRules()) {
            assertTrue(rule.id().matches("[a-z]+\\.[a-z0-9-]+"), rule.id());
            assertTrue(!rule.describe().isBlank(), rule.id());
        }
    }

    @Test
    void exactlyOnceChecksOnlyStopAndTakeNoUserRules() {
        for (ValidatorKey<?> key :
                List.of(
                        ValidatorKey.QUERY_INPUT,
                        ValidatorKey.RESULT,
                        ValidatorKey.PART_NAME,
                        ValidatorKey.ROW)) {
            assertTrue(!key.acceptsUserRules(), key.name());
            BUILT_IN.get(key)
                    .rules()
                    .forEach(rule -> assertEquals(Severity.STOP, rule.severity(), rule.id()));
        }
        Rule<RowCheck> extra =
                Rule.<RowCheck>id("row.extra")
                        .at(Checkpoint.PER_ROW)
                        .stop(ReasonCode.IDENTITY)
                        .describe("x")
                        .when(c -> false)
                        .message(c -> "x");
        assertThrows(
                IllegalArgumentException.class,
                () -> BUILT_IN.with(ValidatorKey.ROW, List.of(extra)));
    }

    @Test
    void userRulesAddAfterTheBuiltInsAndCantReuseAnId() {
        Rule<TableSnapshot> tenant =
                Rule.<TableSnapshot>id("table.tenant")
                        .at(Checkpoint.ON_START)
                        .refuse(ReasonCode.SETTINGS)
                        .describe("the table has a tenant column")
                        .when(t -> false)
                        .message(t -> "add a tenant column");
        Validators extended = BUILT_IN.with(ValidatorKey.TABLE, List.of(tenant));
        List<? extends Rule<TableSnapshot>> rules = extended.get(ValidatorKey.TABLE).rules();
        assertEquals("table.tenant", rules.get(rules.size() - 1).id());
        assertEquals(BUILT_IN.get(ValidatorKey.TABLE).rules().size() + 1, rules.size());

        Rule<TableSnapshot> impostor =
                Rule.<TableSnapshot>id("table.engine")
                        .at(Checkpoint.ON_START)
                        .warn()
                        .describe("any engine")
                        .when(t -> false)
                        .message(t -> "");
        assertThrows(
                IllegalArgumentException.class,
                () -> BUILT_IN.with(ValidatorKey.TABLE, List.of(impostor)));
    }
}
