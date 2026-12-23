package com.clickhouse.kafka.connect.source.validation.rules.table;

import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.model.TableSnapshot;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import com.clickhouse.kafka.connect.source.validation.rule.AbstractRule;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Severity;
import com.clickhouse.kafka.connect.source.validation.rule.Violation;
import java.util.Optional;

final class BlockSettingsOnRule extends AbstractRule<TableSnapshot> {

    BlockSettingsOnRule() {
        super(
                "table.block-settings",
                Checkpoint.ON_START,
                Severity.REFUSE,
                ReasonCode.SETTINGS,
                "`enable_block_number_column` and `enable_block_offset_column` are on");
    }

    @Override
    public Optional<Violation> check(TableSnapshot t) {
        if (t.table().isEmpty()
                || MetadataSource.BLOCK_SETTINGS.stream().allMatch(s -> isOn(t, s))) {
            return Optional.empty();
        }
        return violation(
                "turn on both block settings: ALTER TABLE "
                        + t.name()
                        + " MODIFY SETTING"
                        + " enable_block_number_column = 1, enable_block_offset_column = 1");
    }

    private static boolean isOn(TableSnapshot table, String setting) {
        return table.setting(setting)
                .map(v -> v.equals("1") || v.equalsIgnoreCase("true"))
                .orElse(false);
    }
}
