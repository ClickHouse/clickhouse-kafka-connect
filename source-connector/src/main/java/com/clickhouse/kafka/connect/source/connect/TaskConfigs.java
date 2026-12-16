package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.plan.SweepHashes;
import com.clickhouse.kafka.connect.source.plan.TaskAssignment;
import com.clickhouse.kafka.connect.source.plan.UnitRef;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A task's config: the connector's settings plus its assignment. The plans it holds travel as their
 * stored JSON, so a task hashes exactly the bytes the offsets will hold; the other plans of its
 * sweeps travel as their hashes only.
 */
public final class TaskConfigs {

    public static final String TASK_ID = "task.id";
    public static final String ASSIGNMENT = "task.assignment";

    private static final String PLANS = "plans";
    private static final String UNITS = "units";
    private static final String SLOTS = "slots";
    private static final String CLOSED_SETS = "closed";
    private static final String SWEEPS = "sweeps";
    private static final String ROUNDS = "rounds";
    private static final String PARTITION = "p";
    private static final String SWEEP = "sw";
    private static final String HASHES = "phs";

    /**
     * The most a task config may take in the Connect config topic. Connect writes each task config
     * as one record, {@code {"properties": {…}}} in JSON (connect-runtime 3.9.1, {@code
     * KafkaConfigBackingStore.putTaskConfigs}), and the producer and broker take at most about 1 MB
     * by default; this leaves room for the key and the record batch.
     */
    public static final int MAX_RECORD_BYTES = 900 * 1024;

    private static final String RECORD_FIELD = "properties";

    private static final ObjectMapper JSON = new ObjectMapper();

    private TaskConfigs() {}

    /** The size of a task config as Connect writes it to the config topic. */
    public static long recordBytes(Map<String, String> config) {
        try {
            return JSON.writeValueAsBytes(Map.of(RECORD_FIELD, config)).length;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("a map of strings always serializes", e);
        }
    }

    public static Map<String, String> encode(Map<String, String> connector, TaskAssignment task) {
        ObjectNode assignment = JSON.createObjectNode();
        ArrayNode plans = assignment.putArray(PLANS);
        for (Plan plan : task.heldPlans()) {
            plans.add(StoredPlan.of(plan).json());
        }
        ArrayNode units = assignment.putArray(UNITS);
        for (UnitRef unit : task.units()) {
            units.addArray().add(task.heldPlans().indexOf(unit.plan())).add(unit.unit());
        }
        ArrayNode sweeps = assignment.putArray(SWEEPS);
        for (SweepHashes sweep : task.sweeps()) {
            ObjectNode entry = sweeps.addObject();
            entry.put(PARTITION, sweep.partition());
            entry.put(SWEEP, sweep.sweep());
            ArrayNode hashes = entry.putArray(HASHES);
            sweep.hashes().forEach(hashes::add);
        }
        ArrayNode slots = assignment.putArray(SLOTS);
        task.slots().forEach(slots::add);
        ObjectNode closedSets = assignment.putObject(CLOSED_SETS);
        task.closedSets()
                .forEach((partition, blocks) -> closedSets.put(partition, blocks.toString()));
        ObjectNode rounds = assignment.putObject(ROUNDS);
        task.rounds()
                .forEach(
                        (partition, handedOut) -> {
                            ArrayNode numbers = rounds.putArray(partition);
                            handedOut.forEach(numbers::add);
                        });
        Map<String, String> config = new HashMap<>(connector);
        config.put(TASK_ID, Integer.toString(task.taskId()));
        config.put(ASSIGNMENT, assignment.toString());
        return config;
    }

    /**
     * @throws IdentityConflictException if the assignment can't be read, or a plan it holds isn't
     *     the one its sweep names: the config isn't one the connector wrote
     */
    public static TaskAssignment decode(Map<String, String> config) {
        try {
            JsonNode assignment = JSON.readTree(config.get(ASSIGNMENT));
            List<SweepHashes> sweeps = new ArrayList<>();
            for (JsonNode sweep : assignment.get(SWEEPS)) {
                List<String> hashes = new ArrayList<>();
                sweep.get(HASHES).forEach(hash -> hashes.add(hash.textValue()));
                sweeps.add(
                        new SweepHashes(
                                sweep.get(PARTITION).textValue(),
                                sweep.get(SWEEP).intValue(),
                                hashes));
            }
            List<Plan> plans = new ArrayList<>();
            for (JsonNode plan : assignment.get(PLANS)) {
                plans.add(named(StoredPlan.parse(plan.textValue()), sweeps));
            }
            List<UnitRef> units = new ArrayList<>();
            for (JsonNode unit : assignment.get(UNITS)) {
                units.add(new UnitRef(plans.get(unit.get(0).intValue()), unit.get(1).intValue()));
            }
            List<Integer> slots = new ArrayList<>();
            for (JsonNode slot : assignment.get(SLOTS)) {
                slots.add(slot.intValue());
            }
            Map<String, IntervalSet> closedSets = new HashMap<>();
            for (Map.Entry<String, JsonNode> e : assignment.get(CLOSED_SETS).properties()) {
                closedSets.put(e.getKey(), IntervalSet.parse(e.getValue().textValue()));
            }
            Map<String, List<Integer>> rounds = new HashMap<>();
            for (Map.Entry<String, JsonNode> e : assignment.get(ROUNDS).properties()) {
                List<Integer> numbers = new ArrayList<>();
                e.getValue().forEach(n -> numbers.add(n.intValue()));
                rounds.put(e.getKey(), numbers);
            }
            return new TaskAssignment(
                    Integer.parseInt(config.get(TASK_ID)),
                    units,
                    plans,
                    sweeps,
                    slots,
                    closedSets,
                    rounds);
        } catch (JsonProcessingException | RuntimeException e) {
            throw new IdentityConflictException("the task's assignment is unreadable", e);
        }
    }

    private static Plan named(StoredPlan stored, List<SweepHashes> sweeps) {
        Plan plan = stored.plan();
        for (SweepHashes sweep : sweeps) {
            if (sweep.partition().equals(plan.partition())
                    && sweep.sweep() == plan.sweep()
                    && plan.index() < sweep.hashes().size()
                    && sweep.hashes().get(plan.index()).equals(stored.hash())) {
                return plan;
            }
        }
        throw new IllegalArgumentException(plan + " isn't named by its sweep's hashes");
    }
}
