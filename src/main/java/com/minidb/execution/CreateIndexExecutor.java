package com.minidb.execution;

import com.minidb.index.IndexManager;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.CreateIndexPlan} via {@link IndexManager}.
 */
final class CreateIndexExecutor implements StatementExecutor {

    private final PhysicalPlan.CreateIndexPlan plan;
    private final IndexManager indexManager;

    CreateIndexExecutor(PhysicalPlan.CreateIndexPlan plan, IndexManager indexManager) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.indexManager = Objects.requireNonNull(indexManager, "indexManager must not be null");
    }

    @Override
    public DdlResult execute() throws IOException {
        indexManager.createIndex(plan.indexName(), plan.table().name(), plan.columnIndex());
        return new DdlResult("Index '" + plan.indexName() + "' created.");
    }
}
