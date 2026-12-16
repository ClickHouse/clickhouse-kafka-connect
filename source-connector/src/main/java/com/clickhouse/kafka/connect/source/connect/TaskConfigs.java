package com.clickhouse.kafka.connect.source.connect;

import com.clickhouse.kafka.connect.source.connect.offsets.StoredPlan;
import com.clickhouse.kafka.connect.source.error.IdentityConflictException;
import com.clickhouse.kafka.connect.source.model.IntervalSet;
import com.clickhouse.kafka.connect.source.model.Plan;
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
 * A task's config: the connector's settings plus its assignment. The plans travel as their stored
 * JSON, so a task hashes exactly the bytes the offsets will hold.
 */
public final class TaskConfigs {

    public static final String TASK_ID = "task.id";
    public static final String ASSIGNMENT = "task.assignment";

    private static final String PLANS = "plans";
    private static final String UNITS = "units";
    private static final String SLOTS = "slots";
    private static final String CLOSED_SETS = "closed";

    private static final ObjectMapper JSON = new ObjectMapper();

    private TaskConfigs() {}

    public static Map<String, String> encode(Map<String, String> connector, TaskAssignment task) {
        ObjectNode assignment = JSON.createObjectNode();
        ArrayNode plans = assignment.putArray(PLANS);
        for (Plan plan : task.sweepPlans()) {
            plans.add(StoredPlan.of(plan).json());
        }
        ArrayNode units = assignment.putArray(UNITS);
        for (UnitRef unit : task.units()) {
            units.addArray().add(task.sweepPlans().indexOf(unit.plan())).add(unit.unit());
        }
        ArrayNode slots = assignment.putArray(SLOTS);
        task.slots().forEach(slots::add);
        ObjectNode closedSets = assignment.putObject(CLOSED_SETS);
        task.closedSets()
                .forEach((partition, blocks) -> closedSets.put(partition, blocks.toString()));
        Map<String, String> config = new HashMap<>(connector);
        config.put(TASK_ID, Integer.toString(task.taskId()));
        config.put(ASSIGNMENT, assignment.toString());
        return config;
    }

    /**
     * @throws IdentityConflictException if the assignment can't be read: the config isn't one the
     *     connector wrote
     */
    public static TaskAssignment decode(Map<String, String> config) {
        try {
            JsonNode assignment = JSON.readTree(config.get(ASSIGNMENT));
            List<Plan> plans = new ArrayList<>();
            for (JsonNode plan : assignment.get(PLANS)) {
                plans.add(StoredPlan.parse(plan.textValue()).plan());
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
            return new TaskAssignment(
                    Integer.parseInt(config.get(TASK_ID)), units, plans, slots, closedSets);
        } catch (JsonProcessingException | RuntimeException e) {
            throw new IdentityConflictException("the task's assignment is unreadable", e);
        }
    }
}
