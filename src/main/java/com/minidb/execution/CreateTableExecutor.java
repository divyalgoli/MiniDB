package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan.CreateTablePlan} via {@link Catalog}.
 */
final class CreateTableExecutor implements StatementExecutor {

    private final PhysicalPlan.CreateTablePlan plan;
    private final Catalog catalog;

    CreateTableExecutor(PhysicalPlan.CreateTablePlan plan, Catalog catalog) {
        this.plan = Objects.requireNonNull(plan, "plan must not be null");
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
    }

    @Override
    public DdlResult execute() throws IOException {
        catalog.createTable(plan.tableName(), plan.schema());
        return new DdlResult("Table '" + plan.tableName() + "' created.");
    }
}
