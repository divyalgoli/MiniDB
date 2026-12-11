package com.minidb.execution;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableHeap;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.RID;
import com.minidb.index.IndexManager;
import com.minidb.planner.LogicalPlan;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.UpdatePlan} by draining matched rows from its child scan/filter
 * operator, evaluating all assignments simultaneously against each original tuple, applying
 * updates to {@link TableHeap}, and maintaining B+Tree indexes.
 */
final class UpdateExecutor implements StatementExecutor {

    private final PhysicalPlan.UpdatePlan plan;
    private final Operator childOperator;
    private final IndexManager indexManager;

    UpdateExecutor(PhysicalPlan.UpdatePlan plan, Operator childOperator, IndexManager indexManager) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.childOperator = Objects.requireNonNull(childOperator, "childOperator must not be null");
        this.indexManager = indexManager;
    }

    @Override
    public UpdateResult execute() throws IOException {
        int tableId = plan.table().tableId();
        if (indexManager != null) {
            indexManager.ensureTableConsistent(tableId);
        }

        List<OperatorRow> matchedRows = ExecutionEngine.drainOperator(childOperator);
        TableHeap tableHeap = plan.table().tableHeap();
        Schema schema = plan.table().schema();

        record PendingUpdate(RID rid, Tuple original, Tuple updatedTuple) {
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
                updates.add(new PendingUpdate(row.rid(), original, new Tuple(schema, updatedValues)));
            } catch (IllegalArgumentException ex) {
                throw new ExecutionException("UPDATE constraint violation: " + ex.getMessage(), ex);
            }
        }

        for (PendingUpdate update : updates) {
            RID newRid = tableHeap.updateTuple(update.rid(), update.updatedTuple());
            if (indexManager != null) {
                indexManager.onUpdate(tableId, update.rid(), update.original(), newRid, update.updatedTuple());
            }
        }
        return new UpdateResult(updates.size());
    }
}
