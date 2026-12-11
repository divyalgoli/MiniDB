package com.minidb.execution;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableHeap;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.RID;
import com.minidb.planner.LogicalPlan;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.UpdatePlan} by draining matched rows from its child scan/filter
 * operator, evaluating all assignments simultaneously against each original tuple, and applying
 * updates to {@link TableHeap}.
 */
final class UpdateExecutor implements StatementExecutor {

    private final PhysicalPlan.UpdatePlan plan;
    private final Operator childOperator;

    UpdateExecutor(PhysicalPlan.UpdatePlan plan, Operator childOperator) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.childOperator = Objects.requireNonNull(childOperator, "childOperator must not be null");
    }

    @Override
    public UpdateResult execute() throws IOException {
        List<OperatorRow> matchedRows = ExecutionEngine.drainOperator(childOperator);
        TableHeap tableHeap = plan.table().tableHeap();
        Schema schema = plan.table().schema();

        record PendingUpdate(RID rid, Tuple updatedTuple) {
        }
        List<PendingUpdate> updates = new ArrayList<>(matchedRows.size());

        for (OperatorRow row : matchedRows) {
            Tuple original = row.tuple();
            List<Value> updatedValues = new ArrayList<>(original.getValues());
            for (LogicalPlan.BoundAssignment assignment : plan.assignments()) {
                Value newVal = ExpressionEvaluator.evaluate(assignment.value(), original);
                updatedValues.set(assignment.columnIndex(), newVal);
            }
            try {
                updates.add(new PendingUpdate(row.rid(), new Tuple(schema, updatedValues)));
            } catch (IllegalArgumentException ex) {
                throw new ExecutionException("UPDATE constraint violation: " + ex.getMessage(), ex);
            }
        }

        for (PendingUpdate update : updates) {
            tableHeap.updateTuple(update.rid(), update.updatedTuple());
        }
        return new UpdateResult(updates.size());
    }
}
