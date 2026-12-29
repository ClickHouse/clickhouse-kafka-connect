package com.clickhouse.kafka.connect.source.validation.rules.config;

import java.util.Map;

/** One configured transform: its alias and the connector's properties that configure it. */
public final class Transform {

    private final String alias;
    private final Map<String, String> props;

    Transform(String alias, Map<String, String> props) {
        this.alias = alias;
        this.props = props;
    }

    String alias() {
        return alias;
    }

    /** The transform's own property {@code transforms.<alias>.<name>}, or null. */
    String property(String name) {
        return props.get("transforms." + alias + "." + name);
    }
}
