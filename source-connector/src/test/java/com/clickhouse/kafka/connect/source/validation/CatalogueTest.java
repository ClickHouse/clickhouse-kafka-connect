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
import com.clickhouse.kafka.connect.source.validation.rules.table.RecordFormats;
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
                        "plan",
                        "task-config",
                        "query-input",
                        "result",
                        "part-name",
                        "row",
                        "runtime",
                        "slice-part",
                        "fresh-start"),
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
                        ValidatorKey.ROW,
                        ValidatorKey.SLICE_PART)) {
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

    @Test
    void aRuleWhoseSeverityAndReasonDisagreeIsRefused() {
        Rule<TableSnapshot> refusesAsAWarning =
                new Rule<>() {
                    @Override
                    public String id() {
                        return "table.odd";
                    }

                    @Override
                    public Checkpoint checkpoint() {
                        return Checkpoint.ON_START;
                    }

                    @Override
                    public Severity severity() {
                        return Severity.REFUSE;
                    }

                    @Override
                    public ReasonCode reason() {
                        return ReasonCode.WARNING;
                    }

                    @Override
                    public String describe() {
                        return "odd";
                    }

                    @Override
                    public java.util.Optional<
                                    com.clickhouse.kafka.connect.source.validation.rule.Violation>
                            check(TableSnapshot t) {
                        return java.util.Optional.empty();
                    }
                };
        assertThrows(
                IllegalArgumentException.class,
                () -> BUILT_IN.with(ValidatorKey.TABLE, List.of(refusesAsAWarning)));
    }

    @Test
    void settingsChecksTakeNoUserRulesYet() {
        assertTrue(!ValidatorKey.CONFIG.acceptsUserRules());
        assertTrue(!ValidatorKey.TRANSFORM.acceptsUserRules());
    }

    @Test
    void aMissingTableReportsOnlyThatEvenWithUserRules() {
        Rule<TableSnapshot> needsTheTable =
                Rule.<TableSnapshot>id("table.tenant")
                        .at(Checkpoint.ON_START)
                        .refuse(ReasonCode.SETTINGS)
                        .describe("x")
                        .when(t -> t.table().orElseThrow().engine().isEmpty())
                        .message(t -> "x");
        Validators extended = BUILT_IN.with(ValidatorKey.TABLE, List.of(needsTheTable));
        assertEquals(
                List.of("table shop.orders not found"),
                new Checkpoints(extended)
                                .table(
                                        TableSnapshot.missing("shop.orders"),
                                        RecordFormats.builtIn())
                                .violations()
                                .stream()
                                .map(v -> v.message())
                                .collect(Collectors.toList()));
    }
}
