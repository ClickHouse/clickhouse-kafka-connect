package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.KeyColumnType;
import com.clickhouse.kafka.connect.source.model.KeyRange;
import com.clickhouse.kafka.connect.source.model.Mark;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import com.clickhouse.kafka.connect.source.model.port.MetadataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Cuts a partition's closed set into key tiles from its index marks, reading no table rows (hld-v4
 * §6 D2). Each tile is planned to at most 90% of W rows; where it is cut only decides the balance,
 * never correctness: the tiles' key ranges cover every key once.
 *
 * <p>Rows whose first key column is NULL or NaN fall outside every key range, so they get their own
 * units ({@code isNull(c)}, {@code isNaN(c)}). For that to hold, every range tile then has a bound.
 */
public final class TilePlanner {

    /** A plan's estimated entry size stays below this, well under the 256 KiB offset cap. */
    static final int MAX_PLAN_BYTES = 200_000;

    private static final double FILL = 0.9;
    private static final int UNIT_BYTES = 64;
    private static final int PLAN_BYTES = 256;
    private static final int FINGERPRINT_BYTES = 48;

    private final long tileRows;

    /**
     * @param maxRowsPerTransaction W: no unit is planned above 90% of it, except a single key value
     *     with more rows
     */
    public TilePlanner(long maxRowsPerTransaction) {
        this.tileRows = tileRows(maxRowsPerTransaction);
    }

    /** The most rows a tile is planned to: 90% of W. */
    static long tileRows(long maxRowsPerTransaction) {
        return Math.max(1, (long) (maxRowsPerTransaction * FILL));
    }

    /**
     * How many leading sort-key columns tiles are cut on: the first column if it can be cut on,
     * then each next one that has no NULL or NaN values. A later NULL would drop a row from every
     * tile whose bound splits on an earlier column.
     *
     * @param sortKey {@code [expression, type]} per column
     */
    public static int keyPrefix(List<List<String>> sortKey) {
        if (sortKey.isEmpty() || !KeyColumnType.of(sortKey.get(0).get(1)).cuttable()) {
            return 0;
        }
        int prefix = 1;
        while (prefix < sortKey.size()) {
            KeyColumnType type = KeyColumnType.of(sortKey.get(prefix).get(1));
            if (!type.cuttable() || type.hasEdgeValues()) {
                break;
            }
            prefix++;
        }
        return prefix;
    }

    // the table's own spelling of each key expression, with the index's type for it; the index
    // holds the primary key, which may be a prefix of the sort key
    public static List<List<String>> keyColumns(MetadataSource metadata) {
        List<String> expressions =
                metadata.snapshot().table().orElseThrow().sortingKeyExpressions();
        List<List<String>> types = metadata.sortKey();
        if (types.size() > expressions.size()) {
            throw new IllegalStateException(
                    "sort key " + expressions + " doesn't match the index columns " + types);
        }
        List<List<String>> columns = new ArrayList<>();
        for (int i = 0; i < types.size(); i++) {
            columns.add(List.of(expressions.get(i), types.get(i).get(1)));
        }
        return columns.subList(0, TilePlanner.keyPrefix(columns));
    }

    /**
     * @param keyColumns the key prefix ({@link #keyPrefix}) as {@code [expression as the table
     *     prints it, type]}
     * @param marks the closed set's marks in key order, cut over {@code keyColumns}
     * @return the partition's plans for {@code sweep}, numbered from 0, each of at most {@link
     *     Plan#MAX_UNITS} units and {@link #MAX_PLAN_BYTES}
     */
    public List<Plan> plan(
            String partition,
            int sweep,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<Mark> marks,
            Map<String, String> fingerprints) {
        List<Tile> tiles = keyColumns.isEmpty() ? List.of() : tiles(marks);
        List<PlanUnit> units = new ArrayList<>();
        if (tiles.isEmpty()) {
            // no key, or no value to cut on: one tile of everything, with no edge units
            units.add(PlanUnit.tile(0, KeyRange.all(), totalRows(marks)));
            return List.of(Plan.of(partition, sweep, 0, closedSet, List.of(), units, fingerprints));
        }
        for (Tile tile : tiles) {
            units.add(PlanUnit.tile(units.size(), tile.range, tile.rows));
        }
        // granules starting with NULL or NaN hold the edge rows (both sort last)
        long edgeRows = marks.stream().filter(m -> m.cut().isEmpty()).mapToLong(Mark::rows).sum();
        for (String edge : edgePredicates(keyColumns)) {
            units.add(PlanUnit.tile(units.size(), KeyRange.all(), edge, edgeRows));
        }
        return split(partition, sweep, closedSet, keyColumns, units, fingerprints);
    }

    /**
     * The predicates of the edge units a plan cut on {@code keyColumns} holds, in unit order: the
     * rows whose first key is NULL, then NaN, which no key range holds. A plan without key columns
     * is one tile of everything and has none.
     */
    public static List<String> edgePredicates(List<List<String>> keyColumns) {
        if (keyColumns.isEmpty()) {
            return List.of();
        }
        String first = keyColumns.get(0).get(0);
        KeyColumnType type = KeyColumnType.of(keyColumns.get(0).get(1));
        List<String> edges = new ArrayList<>();
        if (type.nullable()) {
            edges.add("isNull(" + first + ")");
        }
        if (type.floating()) {
            edges.add("isNaN(" + first + ")");
        }
        return edges;
    }

    // Each cut starts a tile at a granule's first key. A value equal to the current tile's first
    // key can't start a new tile (the new one would hold nothing), so a hot value stays one tile.
    private List<Tile> tiles(List<Mark> marks) {
        List<List<String>> cuts = new ArrayList<>();
        List<Long> rows = new ArrayList<>();
        long current = 0;
        Optional<List<String>> tileFirstKey = Optional.empty();
        for (Mark mark : marks) {
            boolean full = current > 0 && current + mark.rows() > tileRows;
            boolean newValue = mark.cut().isPresent() && !mark.cut().equals(tileFirstKey);
            if (full && newValue) {
                cuts.add(mark.cut().get());
                rows.add(current);
                current = 0;
                tileFirstKey = mark.cut();
            } else if (current == 0 && tileFirstKey.isEmpty()) {
                tileFirstKey = mark.cut();
            }
            current += mark.rows();
        }
        rows.add(current);
        if (cuts.isEmpty()) {
            // one tile; with no cut there is no bound to keep NULL and NaN out of it
            Optional<List<String>> any =
                    marks.stream().map(Mark::cut).flatMap(Optional::stream).findFirst();
            if (any.isEmpty()) {
                return List.of();
            }
            return List.of(
                    new Tile(KeyRange.between(List.of(), false, any.get()), 0),
                    new Tile(KeyRange.between(any.get(), false, List.of()), current));
        }
        List<Tile> tiles = new ArrayList<>();
        List<String> lower = List.of();
        for (int i = 0; i < cuts.size(); i++) {
            tiles.add(new Tile(KeyRange.between(lower, false, cuts.get(i)), rows.get(i)));
            lower = cuts.get(i);
        }
        tiles.add(new Tile(KeyRange.between(lower, false, List.of()), rows.get(cuts.size())));
        return tiles;
    }

    private static List<Plan> split(
            String partition,
            int sweep,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<PlanUnit> units,
            Map<String, String> fingerprints) {
        int fixed =
                PLAN_BYTES
                        + closedSet.toString().length()
                        + fingerprints.size() * FINGERPRINT_BYTES;
        List<Plan> plans = new ArrayList<>();
        List<PlanUnit> current = new ArrayList<>();
        int bytes = fixed;
        for (PlanUnit unit : units) {
            int unitBytes = unitBytes(unit);
            boolean full = current.size() == Plan.MAX_UNITS || bytes + unitBytes > MAX_PLAN_BYTES;
            if (full && !current.isEmpty()) {
                plans.add(
                        plan(
                                partition,
                                sweep,
                                plans.size(),
                                closedSet,
                                keyColumns,
                                current,
                                fingerprints));
                current = new ArrayList<>();
                bytes = fixed;
            }
            current.add(renumbered(unit, current.size()));
            bytes += unitBytes;
        }
        plans.add(
                plan(partition, sweep, plans.size(), closedSet, keyColumns, current, fingerprints));
        return plans;
    }

    private static Plan plan(
            String partition,
            int sweep,
            int index,
            IntervalSet closedSet,
            List<List<String>> keyColumns,
            List<PlanUnit> units,
            Map<String, String> fingerprints) {
        return Plan.of(partition, sweep, index, closedSet, keyColumns, units, fingerprints);
    }

    private static PlanUnit renumbered(PlanUnit unit, int index) {
        return unit.extraPredicate().isPresent()
                ? PlanUnit.tile(
                        index, unit.range(), unit.extraPredicate().get(), unit.estimatedRows())
                : PlanUnit.tile(index, unit.range(), unit.estimatedRows());
    }

    /** A conservative estimate of a plan's stored size: escaping can double a literal. */
    static int estimatedEntryBytes(Plan plan) {
        int bytes =
                PLAN_BYTES
                        + plan.closedSet().toString().length()
                        + plan.partFingerprints().size() * FINGERPRINT_BYTES;
        for (PlanUnit unit : plan.units()) {
            bytes += unitBytes(unit);
        }
        return bytes;
    }

    private static int unitBytes(PlanUnit unit) {
        int literals = 0;
        for (List<String> bound :
                List.of(
                        unit.range().lower().orElse(List.of()),
                        unit.range().upper().orElse(List.of()))) {
            for (String literal : bound) {
                literals += literal.length();
            }
        }
        return UNIT_BYTES + 2 * literals + unit.extraPredicate().map(String::length).orElse(0);
    }

    private static long totalRows(List<Mark> marks) {
        return marks.stream().mapToLong(Mark::rows).sum();
    }

    private static final class Tile {
        final KeyRange range;
        final long rows;

        Tile(KeyRange range, long rows) {
            this.range = range;
            this.rows = rows;
        }
    }
}
