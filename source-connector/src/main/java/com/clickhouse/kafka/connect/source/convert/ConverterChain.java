package com.clickhouse.kafka.connect.source.convert;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The user's converters in their configured order, then the built-ins: the first that takes a type.
 */
public final class ConverterChain {

    private final List<ColumnConverter> converters;
    private final ColumnConverter builtIn;

    private ConverterChain(List<ColumnConverter> converters, ColumnConverter builtIn) {
        this.converters = converters;
        this.builtIn = builtIn;
    }

    public static ConverterChain of(List<? extends ColumnConverter> user, ColumnConverter builtIn) {
        List<ColumnConverter> converters = new ArrayList<>(user);
        converters.add(builtIn);
        return new ConverterChain(List.copyOf(converters), builtIn);
    }

    /** Only the built-ins. */
    public static ConverterChain builtIn(ColumnConverter builtIn) {
        return of(List.of(), builtIn);
    }

    /** Empty if some converter takes the type; otherwise why the built-ins refuse it. */
    public Optional<String> refusal(String clickHouseType) {
        for (ColumnConverter converter : converters) {
            if (converter.refusal(clickHouseType).isEmpty()) {
                return Optional.empty();
            }
        }
        return builtIn.refusal(clickHouseType);
    }

    /**
     * @throws IllegalArgumentException if every converter refuses the type
     */
    public ColumnType forColumn(String column, String clickHouseType) {
        for (ColumnConverter converter : converters) {
            if (converter.refusal(clickHouseType).isEmpty()) {
                return converter.forColumn(column, clickHouseType);
            }
        }
        return builtIn.forColumn(column, clickHouseType);
    }
}
