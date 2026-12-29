package com.clickhouse.kafka.connect.source.clickhouse;

// client-v2 decodes a Map into a LinkedHashMap, so duplicate keys collapse into one
final class MapAsEntriesShaper implements QueryShaper {

    @Override
    public String id() {
        return "read.map-as-entries";
    }

    @Override
    public String describe() {
        return "reads a Map as `arrayZip(mapKeys, mapValues)`, so duplicate keys aren't collapsed";
    }

    @Override
    public boolean appliesTo(ParsedColumn column) {
        return column.isMap();
    }

    @Override
    public boolean changesType() {
        return true;
    }

    @Override
    public String shape(ParsedColumn column, String expression) {
        return ReadSql.mapEntries(expression);
    }
}
