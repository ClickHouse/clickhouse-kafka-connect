package com.clickhouse.kafka.connect.source.convert;

import com.clickhouse.data.ClickHouseColumn;
import com.clickhouse.data.ClickHouseDataType;
import com.clickhouse.kafka.connect.source.config.BigIntMode;
import com.clickhouse.kafka.connect.source.config.MapMode;
import com.clickhouse.kafka.connect.source.config.SourceConfig;
import com.clickhouse.kafka.connect.source.config.TypeLabels;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;

/**
 * Maps ClickHouse column types to Connect schemas. Every type is sent exactly or refused: a type
 * that would lose values (sub-millisecond time, JSON, Variant, …) is unsupported and stops the
 * table at start.
 */
public final class TypeMapping {

    static final String PRECISION = "connect.decimal.precision";

    private static final long MILLIS_PER_DAY = 86_400_000L;

    // DateTime64 up to 3 digits is a Connect Timestamp. Finer ones are sent as an INT64 count since
    // the epoch, as Debezium does: microseconds up to 6 digits (MicroTimestamp), else nanoseconds
    // (NanoTimestamp).
    private static final int MAX_MILLI_PRECISION = 3;
    private static final int MAX_MICRO_PRECISION = 6;

    private static final Set<ClickHouseDataType> SCALARS =
            EnumSet.of(
                    ClickHouseDataType.Bool,
                    ClickHouseDataType.Int8,
                    ClickHouseDataType.UInt8,
                    ClickHouseDataType.Int16,
                    ClickHouseDataType.UInt16,
                    ClickHouseDataType.Int32,
                    ClickHouseDataType.UInt32,
                    ClickHouseDataType.Int64,
                    ClickHouseDataType.UInt64,
                    ClickHouseDataType.Int128,
                    ClickHouseDataType.UInt128,
                    ClickHouseDataType.Int256,
                    ClickHouseDataType.UInt256,
                    ClickHouseDataType.Decimal,
                    ClickHouseDataType.Decimal32,
                    ClickHouseDataType.Decimal64,
                    ClickHouseDataType.Decimal128,
                    ClickHouseDataType.Decimal256,
                    ClickHouseDataType.BFloat16,
                    ClickHouseDataType.Float32,
                    ClickHouseDataType.Float64,
                    ClickHouseDataType.String,
                    ClickHouseDataType.FixedString,
                    ClickHouseDataType.UUID,
                    ClickHouseDataType.IPv4,
                    ClickHouseDataType.IPv6,
                    ClickHouseDataType.Date,
                    ClickHouseDataType.Date32,
                    ClickHouseDataType.DateTime,
                    ClickHouseDataType.DateTime32,
                    ClickHouseDataType.DateTime64,
                    ClickHouseDataType.Enum,
                    ClickHouseDataType.Enum8,
                    ClickHouseDataType.Enum16,
                    ClickHouseDataType.Point,
                    ClickHouseDataType.Ring,
                    ClickHouseDataType.LineString,
                    ClickHouseDataType.MultiPoint,
                    ClickHouseDataType.Polygon,
                    ClickHouseDataType.MultiLineString,
                    ClickHouseDataType.MultiPolygon);

    private static final Schema POINT =
            SchemaBuilder.struct()
                    .field("x", Schema.FLOAT64_SCHEMA)
                    .field("y", Schema.FLOAT64_SCHEMA)
                    .build();

    private final TypeLabels labels;
    private final BigIntMode bigInts;
    private final MapMode maps;

    /** The mapping the configured type modes ask for. */
    public static TypeMapping of(SourceConfig config) {
        return new TypeMapping(config.typeLabels(), config.bigIntMode(), config.mapMode());
    }

    public TypeMapping(TypeLabels labels, BigIntMode bigInts, MapMode maps) {
        this.labels = Objects.requireNonNull(labels);
        this.bigInts = Objects.requireNonNull(bigInts);
        this.maps = Objects.requireNonNull(maps);
    }

    /** Why a column of this type can't be sent, or empty if it can. Doesn't depend on the modes. */
    public static Optional<String> unsupported(String clickHouseType) {
        ClickHouseColumn parsed;
        try {
            parsed = ClickHouseColumn.of("c", clickHouseType);
        } catch (IllegalArgumentException e) {
            return Optional.of("the connector doesn't know this type");
        }
        return Optional.ofNullable(problem(parsed, true));
    }

    /**
     * @throws IllegalArgumentException if the type is {@linkplain #unsupported(String) unsupported}
     */
    public ColumnType of(String column, String clickHouseType) {
        Optional<String> problem = unsupported(clickHouseType);
        if (problem.isPresent()) {
            throw new IllegalArgumentException(
                    "column " + column + " has type " + clickHouseType + ": " + problem.get());
        }
        return map(column, ClickHouseColumn.of(column, clickHouseType));
    }

    private static String problem(ClickHouseColumn type, boolean topLevel) {
        ClickHouseDataType dataType = type.getDataType();
        switch (dataType) {
            case Map:
                return topLevel
                        ? problem(type.getNestedColumns(), false)
                        : "a Map inside another type is not supported yet";
            case Array:
                ClickHouseDataType element = type.getNestedColumns().get(0).getDataType();
                // client-v2 builds a typed Java array from the first element, which fails for
                // these: a Point is a double[], and a mapped IPv6 address is an Inet4Address
                if (element == ClickHouseDataType.Point || element == ClickHouseDataType.IPv6) {
                    return "Array(" + element + ") is not supported yet";
                }
                return problem(type.getNestedColumns(), false);
            case Tuple:
            case Nested:
            case SimpleAggregateFunction:
                return problem(type.getNestedColumns(), false);
            default:
                return SCALARS.contains(dataType) ? null : dataType + " is not supported yet";
        }
    }

    private static String problem(List<ClickHouseColumn> types, boolean topLevel) {
        for (ClickHouseColumn type : types) {
            String problem = problem(type, topLevel);
            if (problem != null) {
                return problem;
            }
        }
        return null;
    }

    private ColumnType map(String column, ClickHouseColumn type) {
        switch (type.getDataType()) {
            case Bool:
                return scalar(column, type, SchemaBuilder.bool(), v -> (Boolean) v);
            case Int8:
                return scalar(column, type, SchemaBuilder.int8(), v -> (Byte) v);
            case UInt8:
            case Int16:
                return scalar(column, type, SchemaBuilder.int16(), v -> (Short) v);
            case UInt16:
            case Int32:
                return scalar(column, type, SchemaBuilder.int32(), v -> (Integer) v);
            case UInt32:
            case Int64:
                return scalar(column, type, SchemaBuilder.int64(), v -> (Long) v);
            case UInt64:
            case Int128:
            case UInt128:
            case Int256:
            case UInt256:
                return bigInteger(column, type);
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256:
                return decimal(column, type);
            case BFloat16:
            case Float32:
                return scalar(column, type, SchemaBuilder.float32(), v -> (Float) v);
            case Float64:
                return scalar(column, type, SchemaBuilder.float64(), v -> (Double) v);
            case String:
            case FixedString:
                return scalar(column, type, SchemaBuilder.string(), v -> (String) v);
            case UUID:
                return scalar(column, type, named(uuidName()), v -> ((UUID) v).toString());
            case IPv4:
                return scalar(
                        column,
                        type,
                        named("clickhouse.IPv4"),
                        v -> ((Inet4Address) v).getHostAddress());
            case IPv6:
                return scalar(column, type, named("clickhouse.IPv6"), v -> ipv6((InetAddress) v));
            case Date:
            case Date32:
                return scalar(
                        column,
                        type,
                        Date.builder(),
                        v -> new java.util.Date(((LocalDate) v).toEpochDay() * MILLIS_PER_DAY));
            case DateTime64:
                if (type.getScale() > MAX_MICRO_PRECISION) {
                    return scalar(column, type, epochCount("NanoTimestamp"), v -> nanos(column, v));
                }
                return type.getScale() > MAX_MILLI_PRECISION
                        ? scalar(column, type, epochCount("MicroTimestamp"), TypeMapping::micros)
                        : timestamp(column, type);
            case DateTime:
            case DateTime32:
                return timestamp(column, type);
            case Enum:
            case Enum8:
            case Enum16:
                return scalar(column, type, enumSchema(type), v -> (String) v);
            case Point:
                return new ColumnType(column, POINT, TypeMapping::point);
            case Ring:
            case LineString:
            case MultiPoint:
                return geo(column, 1);
            case Polygon:
            case MultiLineString:
                return geo(column, 2);
            case MultiPolygon:
                return geo(column, 3);
            case Array:
                return array(column, type, map(column, type.getNestedColumns().get(0)));
            case Nested:
                return array(column, type, tuple(column, type.getNestedColumns(), false));
            case Tuple:
                return tuple(column, type.getNestedColumns(), type.isNullable());
            case Map:
                return map(column, type.getNestedColumns());
            case SimpleAggregateFunction:
                return map(column, type.getNestedColumns().get(0));
            default:
                throw new IllegalArgumentException(
                        "unsupported type " + type.getOriginalTypeName());
        }
    }

    private static ColumnType scalar(
            String column,
            ClickHouseColumn type,
            SchemaBuilder schema,
            Function<Object, Object> converter) {
        return new ColumnType(column, build(schema, type.isNullable()), converter);
    }

    private static Schema build(SchemaBuilder schema, boolean optional) {
        return optional ? schema.optional().build() : schema.build();
    }

    private ColumnType bigInteger(String column, ClickHouseColumn type) {
        if (bigInts == BigIntMode.STRING) {
            return scalar(column, type, SchemaBuilder.string(), v -> ((BigInteger) v).toString());
        }
        SchemaBuilder schema =
                Decimal.builder(0).parameter(PRECISION, String.valueOf(type.getPrecision()));
        return scalar(column, type, schema, v -> new BigDecimal((BigInteger) v));
    }

    private static ColumnType decimal(String column, ClickHouseColumn type) {
        int scale = type.getScale();
        SchemaBuilder schema =
                Decimal.builder(scale).parameter(PRECISION, String.valueOf(type.getPrecision()));
        return scalar(
                column,
                type,
                schema,
                v -> {
                    try {
                        return ((BigDecimal) v).setScale(scale, RoundingMode.UNNECESSARY);
                    } catch (ArithmeticException e) {
                        throw new DataException(
                                "column "
                                        + column
                                        + " has "
                                        + v
                                        + ", more digits than scale "
                                        + scale,
                                e);
                    }
                });
    }

    private String uuidName() {
        return labels == TypeLabels.DEBEZIUM ? "io.debezium.data.Uuid" : "clickhouse.UUID";
    }

    private static ColumnType timestamp(String column, ClickHouseColumn type) {
        return scalar(
                column,
                type,
                Timestamp.builder(),
                v -> new java.util.Date(((ZonedDateTime) v).toInstant().toEpochMilli()));
    }

    private SchemaBuilder epochCount(String unit) {
        String prefix = labels == TypeLabels.DEBEZIUM ? "io.debezium.time." : "clickhouse.";
        return SchemaBuilder.int64().name(prefix + unit);
    }

    // exact: at most 6 digits, so the nanoseconds are whole microseconds
    private static Object micros(Object value) {
        Instant instant = ((ZonedDateTime) value).toInstant();
        return Math.addExact(
                Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                instant.getNano() / 1_000);
    }

    // DateTime64(7) and (8) reach 2299, past the INT64 nanosecond range (April 2262)
    private static Object nanos(String column, Object value) {
        Instant instant = ((ZonedDateTime) value).toInstant();
        try {
            return Math.addExact(
                    Math.multiplyExact(instant.getEpochSecond(), 1_000_000_000L),
                    instant.getNano());
        } catch (ArithmeticException e) {
            throw new DataException(
                    "column " + column + " has " + value + ", beyond INT64 nanoseconds", e);
        }
    }

    private SchemaBuilder enumSchema(ClickHouseColumn type) {
        if (labels == TypeLabels.CLICKHOUSE) {
            return named("clickhouse.Enum");
        }
        return named("io.debezium.data.Enum")
                .parameter("allowed", String.join(",", type.getEnumConstants().getNames()));
    }

    private static SchemaBuilder named(String name) {
        return SchemaBuilder.string().name(name);
    }

    private static Object point(Object value) {
        double[] xy = (double[]) value;
        return new Struct(POINT).put("x", xy[0]).put("y", xy[1]);
    }

    private static ColumnType geo(String column, int depth) {
        ColumnType point = new ColumnType(column, POINT, TypeMapping::point);
        ColumnType type = point;
        for (int i = 0; i < depth; i++) {
            type = array(column, false, type);
        }
        return type;
    }

    private static ColumnType array(String column, ClickHouseColumn type, ColumnType element) {
        return array(column, type.isNullable(), element);
    }

    private static ColumnType array(String column, boolean optional, ColumnType element) {
        Schema schema = build(SchemaBuilder.array(element.schema()), optional);
        return new ColumnType(
                column,
                schema,
                v -> {
                    List<Object> out = new ArrayList<>();
                    for (Object item : elements(v)) {
                        out.add(element.toConnect(item));
                    }
                    return out;
                });
    }

    private ColumnType tuple(String column, List<ClickHouseColumn> elements, boolean optional) {
        SchemaBuilder builder = SchemaBuilder.struct();
        List<String> names = new ArrayList<>();
        List<ColumnType> types = new ArrayList<>();
        for (int i = 0; i < elements.size(); i++) {
            ClickHouseColumn element = elements.get(i);
            String name =
                    element.getColumnName().isEmpty() ? "_" + (i + 1) : element.getColumnName();
            ColumnType type = map(column, element);
            builder.field(name, type.schema());
            names.add(name);
            types.add(type);
        }
        Schema schema = build(builder, optional);
        return new ColumnType(
                column,
                schema,
                v -> {
                    List<?> values = elements(v);
                    if (values.size() != types.size()) {
                        throw new DataException(
                                "column "
                                        + column
                                        + " has a tuple of "
                                        + values.size()
                                        + " elements, its type has "
                                        + types.size());
                    }
                    Struct struct = new Struct(schema);
                    for (int i = 0; i < types.size(); i++) {
                        struct.put(names.get(i), types.get(i).toConnect(values.get(i)));
                    }
                    return struct;
                });
    }

    // Maps arrive as their entries (the reader selects arrayZip(mapKeys(c), mapValues(c))):
    // client-v2 would collapse duplicate keys into one entry otherwise.
    private ColumnType map(String column, List<ClickHouseColumn> keyAndValue) {
        ColumnType key = map(column, keyAndValue.get(0));
        ColumnType value = map(column, keyAndValue.get(1));
        if (maps == MapMode.ENTRIES) {
            Schema entry =
                    SchemaBuilder.struct()
                            .field("key", key.schema())
                            .field("value", value.schema())
                            .build();
            return array(
                    column,
                    false,
                    new ColumnType(
                            column,
                            entry,
                            v -> {
                                List<?> pair = elements(v);
                                return new Struct(entry)
                                        .put("key", key.toConnect(pair.get(0)))
                                        .put("value", value.toConnect(pair.get(1)));
                            }));
        }
        return new ColumnType(
                column,
                SchemaBuilder.map(key.schema(), value.schema()).build(),
                v -> {
                    Map<Object, Object> out = new LinkedHashMap<>();
                    for (Object item : elements(v)) {
                        List<?> pair = elements(item);
                        Object k = key.toConnect(pair.get(0));
                        if (out.containsKey(k)) {
                            throw new DataException(
                                    "column "
                                            + column
                                            + " has a Map with a duplicate key '"
                                            + k
                                            + "'; set map.mode=entries to send every entry");
                        }
                        out.put(k, value.toConnect(pair.get(1)));
                    }
                    return out;
                });
    }

    private static List<?> elements(Object value) {
        if (value instanceof List) {
            return (List<?>) value;
        }
        if (value instanceof Object[]) {
            return Arrays.asList((Object[]) value);
        }
        if (value.getClass().isArray()) {
            List<Object> out = new ArrayList<>();
            for (int i = 0; i < Array.getLength(value); i++) {
                out.add(Array.get(value, i));
            }
            return out;
        }
        throw new ClassCastException(value.getClass().getName() + " is not a list");
    }

    // RFC 5952, the form ClickHouse prints. client-v2 hands an IPv4-mapped address over as an
    // Inet4Address, so it's written back in its mapped form.
    static String ipv6(InetAddress address) {
        if (address instanceof Inet4Address) {
            return "::ffff:" + address.getHostAddress();
        }
        byte[] bytes = address.getAddress();
        int[] groups = new int[8];
        for (int i = 0; i < 8; i++) {
            groups[i] = (bytes[2 * i] & 0xff) << 8 | bytes[2 * i + 1] & 0xff;
        }
        int bestStart = -1;
        int bestLength = 1;
        for (int i = 0; i < 8; ) {
            int j = i;
            while (j < 8 && groups[j] == 0) {
                j++;
            }
            if (j - i > bestLength) {
                bestStart = i;
                bestLength = j - i;
            }
            i = Math.max(j, i + 1);
        }
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < 8; i++) {
            if (i == bestStart) {
                out.append("::");
                i += bestLength - 1;
                continue;
            }
            if (out.length() > 0 && out.charAt(out.length() - 1) != ':') {
                out.append(':');
            }
            out.append(Integer.toHexString(groups[i]));
        }
        return out.toString();
    }
}
