package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.validation.Checkpoints;
import com.clickhouse.kafka.connect.source.validation.Validators;

/** Builds the connector's objects: the checks Connect's callbacks run. */
public final class ConnectorFactory {

    private ConnectorFactory() {}

    /** The validators the connector and its tasks run; user rules are added here. */
    public static Validators validators() {
        return Validators.builtIn();
    }

    /** For {@code validate()} and {@code start()}, which Connect may call on a fresh instance. */
    public static Checkpoints checkpoints() {
        return new Checkpoints(validators());
    }
}
