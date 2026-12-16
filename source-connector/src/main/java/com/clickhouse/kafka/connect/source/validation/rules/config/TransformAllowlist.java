package com.clickhouse.kafka.connect.source.validation.rules.config;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The transforms that can run on this connector's records: ones that change a record but never drop
 * it or create new ones.
 */
final class TransformAllowlist {

    private static final String PKG = "org.apache.kafka.connect.transforms.";

    private static final Set<String> ALLOWED =
            Set.of(
                    PKG + "InsertField$Key",
                    PKG + "InsertField$Value",
                    PKG + "ReplaceField$Key",
                    PKG + "ReplaceField$Value",
                    PKG + "MaskField$Key",
                    PKG + "MaskField$Value",
                    PKG + "Cast$Key",
                    PKG + "Cast$Value",
                    PKG + "TimestampConverter$Key",
                    PKG + "TimestampConverter$Value",
                    PKG + "Flatten$Key",
                    PKG + "Flatten$Value",
                    PKG + "HoistField$Key",
                    PKG + "HoistField$Value",
                    PKG + "ExtractField$Key",
                    PKG + "ExtractField$Value",
                    PKG + "SetSchemaMetadata$Key",
                    PKG + "SetSchemaMetadata$Value",
                    PKG + "ValueToKey",
                    PKG + "RegexRouter",
                    PKG + "TimestampRouter",
                    PKG + "HeaderFrom$Key",
                    PKG + "HeaderFrom$Value",
                    PKG + "InsertHeader");

    private static final String IDENTITY_HEADER_PREFIX = "ch.";

    private TransformAllowlist() {}

    /** Why the transform with this alias can't be used, or empty if it can. */
    static Optional<String> refusal(String alias, Map<String, String> props) {
        String type = props.get("transforms." + alias + ".type");
        if (type == null || !ALLOWED.contains(type.trim())) {
            return Optional.of(
                    "transform "
                            + alias
                            + " ("
                            + type
                            + ") is not allowed: it can drop or reorder records");
        }
        if (writesIdentityHeader(props.get("transforms." + alias + ".header"))
                || writesIdentityHeader(props.get("transforms." + alias + ".headers"))) {
            return Optional.of(
                    "transform "
                            + alias
                            + " may not write the "
                            + IDENTITY_HEADER_PREFIX
                            + "* identity headers");
        }
        return Optional.empty();
    }

    private static boolean writesIdentityHeader(String headers) {
        return headers != null
                && Arrays.stream(headers.split(","))
                        .anyMatch(h -> h.trim().startsWith(IDENTITY_HEADER_PREFIX));
    }
}
