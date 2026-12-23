package com.clickhouse.kafka.connect.source.validation.rules.config;

import com.clickhouse.kafka.connect.source.config.Mode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.config.SupportedConverter;
import com.clickhouse.kafka.connect.source.error.ReasonCode;
import com.clickhouse.kafka.connect.source.validation.rule.Checkpoint;
import com.clickhouse.kafka.connect.source.validation.rule.Rule;
import com.clickhouse.kafka.connect.source.validation.rule.Validator;
import java.util.Map;

/**
 * The Kafka Connect settings the connector doesn't own but that decide whether records can be lost
 * or duplicated, in the order they're checked. Defaults are Connect's own. Shown in {@code
 * validate()} against their setting, and refused at start.
 */
public final class ConfigRules {

    private static final String TRANSFORMS = "transforms";

    static final Rule<ConnectorSettings> EXACTLY_ONCE_REQUIRED =
            Rule.<ConnectorSettings>id("config.exactly-once-support")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("`exactly.once.support` is `required`")
                    .when(
                            s ->
                                    !"required"
                                            .equals(
                                                    s.normalized(
                                                            "exactly.once.support", "requested")))
                    .message(
                            s ->
                                    "exactly.once.support must be \"required\": this connector only"
                                            + " runs exactly-once");

    static final Rule<ConnectorSettings> CONNECTOR_BOUNDARY =
            Rule.<ConnectorSettings>id("config.transaction-boundary")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("`transaction.boundary` is `connector`")
                    .when(s -> !s.connectorBoundary())
                    .message(
                            s ->
                                    "transaction.boundary must be \"connector\": the connector"
                                            + " commits after each whole unit");

    // A dropped record still moves the committed offset past its row.
    static final Rule<ConnectorSettings> NO_TOLERANCE_ALL =
            Rule.<ConnectorSettings>id("config.errors-tolerance")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("`errors.tolerance` isn't `all`")
                    .when(s -> "all".equals(s.get("errors.tolerance", "none")))
                    .message(
                            s ->
                                    "errors.tolerance=all can drop records silently and is not allowed");

    // Connect below 4.0 can drop a record on a converter retry unless retries are unlimited.
    static final Rule<ConnectorSettings> UNLIMITED_RETRY =
            Rule.<ConnectorSettings>id("config.errors-retry-timeout")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("below Kafka Connect 4.0, `errors.retry.timeout` is `-1`")
                    .when(
                            s ->
                                    !WorkerVersion.isAtLeast4(s.workerVersion())
                                            && !"-1"
                                                    .equals(
                                                            s.get("errors.retry.timeout", "0")
                                                                    .trim()))
                    .message(
                            s ->
                                    "on Kafka Connect below 4.0, set errors.retry.timeout=-1 (KAFKA-18073)");

    // The control record (a STRING value, no key, no timestamp) passes through the transforms like
    // any record: a field transform fails on it and a router sends it elsewhere, so the start set
    // is never committed and the connector never starts.
    static final Rule<ConnectorSettings> NO_TRANSFORMS_IN_INCREMENTAL =
            Rule.<ConnectorSettings>id("config.incremental-without-transforms")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("in `incremental` mode, no transform is configured")
                    .when(
                            s ->
                                    Mode.INCREMENTAL
                                                    .configValue()
                                                    .equals(
                                                            s.normalized(
                                                                    SourceConfig.MODE,
                                                                    Mode.SNAPSHOT_THEN_INCREMENTAL
                                                                            .configValue()))
                                            && !s.transforms().isEmpty())
                    .message(
                            s ->
                                    "mode=incremental can't run transforms: its control record"
                                            + " passes through them and they fail on it or route"
                                            + " it away; remove the transforms, or use"
                                            + " mode=snapshot_then_incremental");

    // The URL's scheme alone decides whether the client encrypts; TLS settings on an http:// URL
    // would be ignored, and the connection would run in plain text.
    static final Rule<ConnectorSettings> TLS_NEEDS_HTTPS =
            Rule.<ConnectorSettings>id("config.tls-needs-https")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe(
                            "with `clickhouse.ssl` or a trust store, `clickhouse.url` is"
                                    + " `https://`")
                    .when(ConnectorSettings::tlsWithoutHttps)
                    .message(
                            s ->
                                    "clickhouse.ssl and the trust store need an https:// URL: an"
                                            + " http:// URL connects in plain text; set"
                                            + " clickhouse.url to https://…");

    static final ConverterSettingRule VALUE_CONVERTER =
            new ConverterSettingRule(
                    "config.value-converter",
                    SupportedConverter.VALUE_CONVERTER,
                    "column",
                    "",
                    s -> true);

    static final ConverterSettingRule KEY_CONVERTER =
            new ConverterSettingRule(
                    "config.key-converter",
                    SupportedConverter.KEY_CONVERTER,
                    "key column",
                    "with `record.key.columns`, ",
                    ConnectorSettings::hasKeyColumns);

    static final Rule<Transform> TRANSFORM_ALLOWED =
            Rule.<Transform>id("config.transform-allowed")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe(
                            "each transform changes records but never drops or reorders them,"
                                    + " or changes their column types")
                    .when(t -> !TransformAllowlist.allows(t))
                    .message(
                            t ->
                                    "transform "
                                            + t.alias()
                                            + " ("
                                            + t.property("type")
                                            + ") is not allowed: it can drop or reorder records, or"
                                            + " change the types the converter writes");

    static final Rule<Transform> NO_IDENTITY_HEADERS =
            Rule.<Transform>id("config.transform-identity-headers")
                    .at(Checkpoint.ON_VALIDATE)
                    .refuse(ReasonCode.SETTINGS)
                    .describe("no transform writes the `ch.*` identity headers")
                    .when(TransformAllowlist::writesIdentityHeader)
                    .message(
                            t ->
                                    "transform "
                                            + t.alias()
                                            + " may not write the "
                                            + TransformAllowlist.IDENTITY_HEADER_PREFIX
                                            + "* identity headers");

    private static final Map<String, String> SETTING_BY_RULE =
            Map.of(
                    EXACTLY_ONCE_REQUIRED.id(),
                    "exactly.once.support",
                    CONNECTOR_BOUNDARY.id(),
                    "transaction.boundary",
                    NO_TOLERANCE_ALL.id(),
                    "errors.tolerance",
                    UNLIMITED_RETRY.id(),
                    "errors.retry.timeout",
                    VALUE_CONVERTER.id(),
                    VALUE_CONVERTER.setting(),
                    KEY_CONVERTER.id(),
                    KEY_CONVERTER.setting(),
                    TRANSFORM_ALLOWED.id(),
                    TRANSFORMS,
                    NO_IDENTITY_HEADERS.id(),
                    TRANSFORMS,
                    NO_TRANSFORMS_IN_INCREMENTAL.id(),
                    TRANSFORMS,
                    TLS_NEEDS_HTTPS.id(),
                    SourceConfig.URL);

    private ConfigRules() {}

    public static Validator<ConnectorSettings> settings() {
        return Validator.all(
                EXACTLY_ONCE_REQUIRED,
                CONNECTOR_BOUNDARY,
                NO_TOLERANCE_ALL,
                UNLIMITED_RETRY,
                NO_TRANSFORMS_IN_INCREMENTAL,
                TLS_NEEDS_HTTPS,
                VALUE_CONVERTER,
                KEY_CONVERTER);
    }

    /** Each transform reports its first problem. */
    public static Validator<Transform> transform() {
        return Validator.first(TRANSFORM_ALLOWED, NO_IDENTITY_HEADERS);
    }

    /** Whether the settings let the connector end each transaction itself, as it must. */
    public static boolean definesTransactionBoundaries(Map<String, String> props) {
        return new ConnectorSettings(props, "").connectorBoundary();
    }

    /** The setting {@code validate()} shows a config rule's problem against. */
    public static String settingOf(String ruleId) {
        String setting = SETTING_BY_RULE.get(ruleId);
        if (setting == null) {
            throw new IllegalArgumentException(ruleId + " isn't a config rule");
        }
        return setting;
    }
}
