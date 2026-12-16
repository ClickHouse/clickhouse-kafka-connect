package com.clickhouse.kafka.connect.source.clickhouse;

import com.clickhouse.client.api.sql.SQLUtils;

// client-v2 decodes text as UTF-8 and silently replaces bytes that aren't, so a column holding text
// anywhere in its type stops the read instead. toString renders nested values with their bytes, so
// one check covers Array, Map and Tuple elements too.
final class TextValidUtf8Shaper implements QueryShaper {

    @Override
    public String id() {
        return "read.text-valid-utf8";
    }

    @Override
    public String describe() {
        return "makes the server throw on text that isn't valid UTF-8, at any depth";
    }

    @Override
    public boolean appliesTo(ParsedColumn column) {
        return column.holdsText();
    }

    @Override
    public boolean changesType() {
        return false;
    }

    @Override
    public String shape(ParsedColumn column, String expression) {
        String message =
                SQLUtils.escapeSingleQuotes(
                        "column " + column.name() + " holds a value that is not valid UTF-8");
        return ReadSql.validUtf8(column.quotedName(), expression, message);
    }
}
