package com.minidb.execution;

import com.minidb.catalog.TableHeap;
import com.minidb.index.IndexManager;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.DeletePlan} by draining matched {@code RID}s from its child
 * operator, deleting them from {@link TableHeap}, and removing corresponding B+Tree entries.
 */
final class DeleteExecutor implements StatementExecutor {

    private final PhysicalPlan.DeletePlan plan;
    private final Operator childOperator;
    private final IndexManager indexManager;

    DeleteExecutor(PhysicalPlan.DeletePlan plan, Operator childOperator, IndexManager indexManager) {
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
        int deleted = 0;
        for (OperatorRow row : matchedRows) {
            if (tableHeap.deleteTuple(row.rid())) {
                deleted++;
                if (indexManager != null) {
                    indexManager.onDelete(tableId, row.rid(), row.tuple());
                }
            }
        }
        return new UpdateResult(deleted);
    }
}
