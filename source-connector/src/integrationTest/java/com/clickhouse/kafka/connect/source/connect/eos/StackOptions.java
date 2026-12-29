package com.clickhouse.kafka.connect.source.connect.eos;

import java.nio.file.Path;
import java.util.Optional;

/** How a {@link ConnectStack} is built: the plugin jar, the worker's heap, a Schema Registry. */
public final class StackOptions {

    /** The shadow jar Gradle builds for the integration tests. */
    static final String PLUGIN_JAR_PROPERTY = "source.plugin.jar";

    private final Path pluginJar;
    private final String workerHeap;
    private final boolean schemaRegistry;

    private StackOptions(Path pluginJar, String workerHeap, boolean schemaRegistry) {
        this.pluginJar = pluginJar.toAbsolutePath();
        this.workerHeap = workerHeap;
        this.schemaRegistry = schemaRegistry;
    }

    /** The build under test, the image's default heap, no Schema Registry. */
    public static StackOptions defaults() {
        return new StackOptions(Path.of(System.getProperty(PLUGIN_JAR_PROPERTY)), null, false);
    }

    public StackOptions withPluginJar(Path jar) {
        return new StackOptions(jar, workerHeap, schemaRegistry);
    }

    /** A maximum heap for the worker JVM, as {@code -Xmx} takes it ({@code 4g}). */
    public StackOptions withWorkerHeap(String heap) {
        return new StackOptions(pluginJar, heap, schemaRegistry);
    }

    public StackOptions withSchemaRegistry() {
        return new StackOptions(pluginJar, workerHeap, true);
    }

    Path pluginJar() {
        return pluginJar;
    }

    Optional<String> workerHeap() {
        return Optional.ofNullable(workerHeap);
    }

    boolean schemaRegistry() {
        return schemaRegistry;
    }
}
