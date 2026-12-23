package com.clickhouse.kafka.connect.source.model;

import java.util.List;

/**
 * A read's columns as the server returned them, next to the ones the task started with. The adapter
 * fills it from its client's types, so the rules see no client classes.
 */
public final class ResultHeader {

    private final List<ResultColumn> expected;
    private final List<ResultColumn> returned;

    public ResultHeader(List<ResultColumn> expected, List<ResultColumn> returned) {
        this.expected = List.copyOf(expected);
        this.returned = List.copyOf(returned);
    }

    public List<ResultColumn> expected() {
        return expected;
    }

    public List<ResultColumn> returned() {
        return returned;
    }

    /** One column: its name, its type as printed, and the form two types are compared in. */
    public static final class ResultColumn {
        private final String name;
        private final String type;
        private final String comparableForm;

        public ResultColumn(String name, String type, String comparableForm) {
            this.name = name;
            this.type = type;
            this.comparableForm = comparableForm;
        }

        public String name() {
            return name;
        }

        public String type() {
            return type;
        }

        /** Equal for two types that send the same values. */
        public String comparableForm() {
            return comparableForm;
        }
    }
}
