package com.clickhouse.kafka.connect.source.convert;

import java.util.Objects;
import java.util.function.Function;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;

/** How one ClickHouse column, or one element of it, is sent: its Connect schema and converter. */
public final class ColumnType {

    private final String column;
    private final Schema schema;
    private final Function<Object, Object> converter;

    /** For a converter: values of {@code column} are sent with {@code schema}, as converted. */
    public static ColumnType of(String column, Schema schema, Function<Object, Object> converter) {
        return new ColumnType(column, schema, converter);
    }

    ColumnType(String column, Schema schema, Function<Object, Object> converter) {
        this.column = Objects.requireNonNull(column);
        this.schema = Objects.requireNonNull(schema);
        this.converter = Objects.requireNonNull(converter);
    }

    public Schema schema() {
        return schema;
    }

    /**
     * Converts a value as client-v2 decodes it into the Connect value for {@link #schema()}.
     *
     * @throws DataException if the value can't be sent exactly
     */
    public Object toConnect(Object value) {
        if (value == null) {
            if (schema.isOptional()) {
                return null;
            }
            throw new DataException("column " + column + " has a null value but isn't Nullable");
        }
        try {
            return converter.apply(value);
        } catch (ClassCastException e) {
            throw new DataException(
                    "column "
                            + column
                            + " has a value of class "
                            + value.getClass().getName()
                            + ", which doesn't fit its schema "
                            + schema.type(),
                    e);
        }
    }

    String column() {
        return column;
    }
}
