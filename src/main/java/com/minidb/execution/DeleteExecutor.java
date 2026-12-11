package com.minidb.execution;

import com.minidb.catalog.TableHeap;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.DeletePlan} by draining matched {@code RID}s from its child
 * operator and deleting them from {@link TableHeap}.
 */
final class DeleteExecutor implements StatementExecutor {

    private final PhysicalPlan.DeletePlan plan;
    private final Operator childOperator;

    DeleteExecutor(PhysicalPlan.DeletePlan plan, Operator childOperator) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.childOperator = Objects.requireNonNull(childOperator, "childOperator must not be null");
    }

    @Override
    public UpdateResult execute() throws IOException {
        List<OperatorRow> matchedRows = ExecutionEngine.drainOperator(childOperator);
        TableHeap tableHeap = plan.table().tableHeap();
        int deleted = 0;
        for (OperatorRow row : matchedRows) {
            if (tableHeap.deleteTuple(row.rid())) {
                deleted++;
            }
        }
        return new UpdateResult(deleted);
    }
}
