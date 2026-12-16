package com.clickhouse.kafka.connect.source.plan;

import com.clickhouse.kafka.connect.source.model.Plan;
import com.clickhouse.kafka.connect.source.model.PlanUnit;
import java.util.Objects;

/** One unit of a plan, as a task is assigned it. */
public final class UnitRef {

    private final Plan plan;
    private final int unit;

    public UnitRef(Plan plan, int unit) {
        if (unit < 0 || unit >= plan.units().size()) {
            throw new IllegalArgumentException(plan + " has no unit " + unit);
        }
        this.plan = plan;
        this.unit = unit;
    }

    public Plan plan() {
        return plan;
    }

    public int unit() {
        return unit;
    }

    public PlanUnit planUnit() {
        return plan.units().get(unit);
    }

    public String partition() {
        return plan.partition();
    }

    public long estimatedRows() {
        return planUnit().estimatedRows();
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof UnitRef)) {
            return false;
        }
        UnitRef other = (UnitRef) o;
        return unit == other.unit && plan.equals(other.plan);
    }

    @Override
    public int hashCode() {
        return Objects.hash(plan, unit);
    }

    @Override
    public String toString() {
        return plan.partition() + "/" + plan.sweep() + "/" + plan.index() + "/" + unit;
    }
}
