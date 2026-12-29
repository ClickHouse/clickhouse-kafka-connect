package com.clickhouse.kafka.connect.source.validation.rules.runtime;

import com.clickhouse.kafka.connect.source.model.LoggedStatement;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What a logged statement did to the source table's parts: put parts into it that another table
 * numbered, or take whole partitions out of it. Only the statement's own target counts: copying a
 * partition from the table into another leaves the table alone. A statement whose target can't be
 * read counts against the table, so a statement the parser misreads stops rather than passes.
 */
final class TableStatements {

    enum Effect {
        /** {@code ATTACH PARTITION|PART}, {@code REPLACE PARTITION}, a {@code MOVE} into it. */
        ATTACHES,
        /** {@code TRUNCATE}, {@code DROP|DETACH|REPLACE PARTITION}, a {@code MOVE} out of it. */
        REMOVES
    }

    private static final String IDENTIFIER =
            "(?:`(?:[^`\\\\]|\\\\.)+`|\"(?:[^\"\\\\]|\\\\.)+\"|\\w+)";
    private static final String NAME = "(" + IDENTIFIER + "(?:\\s*\\.\\s*" + IDENTIFIER + ")?)";

    private static final Pattern LEADING_COMMENTS =
            Pattern.compile("\\A(?:\\s+|--[^\\n]*(?:\\n|\\z)|/\\*.*?\\*/)*", Pattern.DOTALL);
    private static final Pattern ALTER =
            Pattern.compile("\\AALTER\\s+TABLE\\s+" + NAME, Pattern.CASE_INSENSITIVE);
    private static final Pattern TRUNCATE =
            Pattern.compile(
                    "\\ATRUNCATE\\s+(?:TEMPORARY\\s+)?(?:TABLE\\s+)?(?:IF\\s+EXISTS\\s+)?" + NAME,
                    Pattern.CASE_INSENSITIVE);
    private static final Pattern ATTACH =
            Pattern.compile("\\bATTACH\\s+PART(?:ITION)?\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern REPLACE =
            Pattern.compile("\\bREPLACE\\s+PARTITION\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern DROP =
            Pattern.compile("\\b(?:DROP|DETACH)\\s+PARTITION\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern MOVE_TO_TABLE =
            Pattern.compile(
                    "\\bMOVE\\s+PARTITION\\b.*?\\bTO\\s+TABLE\\s+" + NAME,
                    Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern TRUNCATE_WORD =
            Pattern.compile("\\bTRUNCATE\\b", Pattern.CASE_INSENSITIVE);

    private TableStatements() {}

    static Set<Effect> effects(LoggedStatement statement, String database, String table) {
        String query = LEADING_COMMENTS.matcher(statement.query()).replaceFirst("");
        Matcher truncate = TRUNCATE.matcher(query);
        if (truncate.find()) {
            return isTable(truncate.group(1), statement, database, table)
                    ? EnumSet.of(Effect.REMOVES)
                    : EnumSet.noneOf(Effect.class);
        }
        Matcher alter = ALTER.matcher(query);
        if (!alter.find()) {
            return unreadable(query);
        }
        boolean target = isTable(alter.group(1), statement, database, table);
        Set<Effect> effects = EnumSet.noneOf(Effect.class);
        Optional<String> moveDestination = moveDestination(query);
        if (moveDestination.isPresent()) {
            boolean into = isTable(moveDestination.get(), statement, database, table);
            if (into && !target) {
                effects.add(Effect.ATTACHES);
            } else if (target && !into) {
                effects.add(Effect.REMOVES);
            }
        }
        if (target) {
            effects.addAll(targetEffects(query));
        }
        return effects;
    }

    // a statement the parser can't place is read for what it might do, as if aimed at the table
    private static Set<Effect> unreadable(String query) {
        Set<Effect> effects = targetEffects(query);
        if (TRUNCATE_WORD.matcher(query).find() || MOVE_TO_TABLE.matcher(query).find()) {
            effects.add(Effect.REMOVES);
        }
        if (MOVE_TO_TABLE.matcher(query).find()) {
            effects.add(Effect.ATTACHES);
        }
        return effects;
    }

    private static Set<Effect> targetEffects(String query) {
        Set<Effect> effects = EnumSet.noneOf(Effect.class);
        if (ATTACH.matcher(query).find() || REPLACE.matcher(query).find()) {
            effects.add(Effect.ATTACHES);
        }
        if (DROP.matcher(query).find() || REPLACE.matcher(query).find()) {
            effects.add(Effect.REMOVES);
        }
        return effects;
    }

    private static Optional<String> moveDestination(String query) {
        Matcher move = MOVE_TO_TABLE.matcher(query);
        return move.find() ? Optional.of(move.group(1)) : Optional.empty();
    }

    private static boolean isTable(
            String name, LoggedStatement statement, String database, String table) {
        String[] parts = splitName(name);
        String nameDatabase = parts.length == 2 ? parts[0] : statement.currentDatabase();
        String nameTable = parts[parts.length - 1];
        return nameDatabase.equals(database) && nameTable.equals(table);
    }

    // db.table or table, each part plain, `back-quoted` or "double-quoted"
    private static String[] splitName(String name) {
        Matcher m = Pattern.compile(IDENTIFIER).matcher(name);
        String first = null;
        String second = null;
        while (m.find()) {
            if (first == null) {
                first = unquote(m.group());
            } else {
                second = unquote(m.group());
            }
        }
        return second == null ? new String[] {first} : new String[] {first, second};
    }

    private static String unquote(String identifier) {
        char quote = identifier.charAt(0);
        if (quote != '`' && quote != '"') {
            return identifier;
        }
        return identifier.substring(1, identifier.length() - 1).replaceAll("\\\\(.)", "$1");
    }
}
