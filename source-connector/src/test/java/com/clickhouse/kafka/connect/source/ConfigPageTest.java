package com.clickhouse.kafka.connect.source;

import com.clickhouse.kafka.connect.source.config.SourceConfig;
import java.nio.file.Path;
import java.util.Locale;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.ConfigKey;
import org.apache.kafka.common.config.types.Password;
import org.junit.jupiter.api.Test;

/**
 * docs/config.md is generated from {@code SourceConfig.CONFIG_DEF}; GOLDEN_UPDATE=1 rewrites it.
 */
class ConfigPageTest {

    private static final String INTRO =
            "# Source connector settings\n\n"
                    + "Generated from `SourceConfig.CONFIG_DEF` by `ConfigPageTest` (run it with"
                    + " `GOLDEN_UPDATE=1` to rewrite this page); never edit it by hand. These are"
                    + " the connector's own settings. The Kafka Connect settings it checks"
                    + " (`exactly.once.support`, `transaction.boundary`, the converters, the"
                    + " transforms…) are on the [checks page](rules.md#settings), and what to do"
                    + " about each is in the [runbook](runbook.md).\n";

    static String page() {
        ConfigDef def = SourceConfig.CONFIG_DEF;
        StringBuilder out = new StringBuilder(INTRO);
        for (String group : def.groups()) {
            out.append("\n## ").append(group).append("\n\n");
            out.append("| Key | Type | Default | Valid values | Importance | Description |\n");
            out.append("|---|---|---|---|---|---|\n");
            for (ConfigKey key : def.configKeys().values()) {
                if (!group.equals(key.group)) {
                    continue;
                }
                out.append("| `")
                        .append(key.name)
                        .append("` | ")
                        .append(key.type.name().toLowerCase(Locale.ROOT))
                        .append(" | ")
                        .append(defaultOf(key))
                        .append(" | ")
                        .append(validValues(key))
                        .append(" | ")
                        .append(key.importance.name().toLowerCase(Locale.ROOT))
                        .append(" | ")
                        .append(cell(key.documentation))
                        .append(" |\n");
            }
        }
        return out.toString();
    }

    private static String defaultOf(ConfigKey key) {
        if (key.defaultValue == ConfigDef.NO_DEFAULT_VALUE) {
            return "required";
        }
        if (key.defaultValue == null) {
            return "none";
        }
        // a password's default would print as [hidden]
        String value =
                key.type == ConfigDef.Type.PASSWORD
                        ? ((Password) key.defaultValue).value()
                        : ConfigDef.convertToString(key.defaultValue, key.type);
        return value.isEmpty() ? "\"\"" : "`" + value + "`";
    }

    private static String validValues(ConfigKey key) {
        if (key.validator != null) {
            return cell(key.validator.toString());
        }
        return key.type == ConfigDef.Type.BOOLEAN ? "true, false" : "";
    }

    private static String cell(String text) {
        return text.replace("|", "\\|").replace("<", "&lt;").replace(">", "&gt;");
    }

    @Test
    void thePageListsEverySettingWithItsDefaultAndValidValues() {
        Golden.assertFileMatches(Path.of("docs/config.md"), page());
    }
}
