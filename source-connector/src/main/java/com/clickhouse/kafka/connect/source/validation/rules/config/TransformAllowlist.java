package com.clickhouse.kafka.connect.source.validation.rules.config;

import java.util.Arrays;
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

    static final String IDENTITY_HEADER_PREFIX = "ch.";

    private TransformAllowlist() {}

    static boolean allows(Transform transform) {
        String type = transform.property("type");
        return type != null && ALLOWED.contains(type.trim());
    }

    static boolean writesIdentityHeader(Transform transform) {
        return writesIdentityHeader(transform.property("header"))
                || writesIdentityHeader(transform.property("headers"));
    }

    private static boolean writesIdentityHeader(String headers) {
        return headers != null
                && Arrays.stream(headers.split(","))
                        .anyMatch(h -> h.trim().startsWith(IDENTITY_HEADER_PREFIX));
    }
}
