package com.minidb.execution;

import com.minidb.catalog.Schema;
import com.minidb.catalog.TableHeap;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.RID;
import com.minidb.index.IndexManager;
import com.minidb.planner.BoundExpression;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.InsertPlan}, validating all materialized tuples before writing
 * and maintaining any B+Tree indexes on the target table.
 */
final class InsertExecutor implements StatementExecutor {

    private final PhysicalPlan.InsertPlan plan;
    private final IndexManager indexManager;

    InsertExecutor(PhysicalPlan.InsertPlan plan, IndexManager indexManager) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.indexManager = indexManager;
    }

    @Override
    public UpdateResult execute() throws IOException {
        int tableId = plan.table().tableId();
        if (indexManager != null) {
            indexManager.ensureTableConsistent(tableId);
        }

        TableHeap tableHeap = plan.table().tableHeap();
        Schema schema = plan.table().schema();
        List<Tuple> tuplesToInsert = new ArrayList<>(plan.rows().size());

        for (List<BoundExpression> rowExprs : plan.rows()) {
            List<Value> values = new ArrayList<>(rowExprs.size());
            for (BoundExpression expr : rowExprs) {
                values.add(ExpressionEvaluator.evaluate(expr, null));
            }
            try {
                tuplesToInsert.add(new Tuple(schema, values));
            } catch (IllegalArgumentException ex) {
                throw new ExecutionException("INSERT constraint violation: " + ex.getMessage(), ex);
            }
        }

        for (Tuple tuple : tuplesToInsert) {
            RID rid = tableHeap.insertTuple(tuple);
            if (indexManager != null) {
                indexManager.onInsert(tableId, rid, tuple);
            }
        }
        return new UpdateResult(tuplesToInsert.size());
    }
}
