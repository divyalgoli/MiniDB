package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.planner.PhysicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan} trees, dispatching {@code SELECT} plans through Volcano
 * {@link Operator} pipelines and DML/DDL plans through dedicated {@link StatementExecutor}s.
 */
public final class ExecutionEngine {

    private final Catalog catalog;

    public ExecutionEngine(Catalog catalog) {
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
    }

    public ExecutionResult execute(PhysicalPlan plan) throws IOException {
        Objects.requireNonNull(plan, "plan must not be null");
        return switch (plan) {
            case PhysicalPlan.CreateTablePlan create -> new CreateTableExecutor(create, catalog).execute();
            case PhysicalPlan.InsertPlan insert -> new InsertExecutor(insert).execute();
            case PhysicalPlan.UpdatePlan update ->
                    new UpdateExecutor(update, buildRowOperator(update.child())).execute();
            case PhysicalPlan.DeletePlan delete ->
                    new DeleteExecutor(delete, buildRowOperator(delete.child())).execute();
            case PhysicalPlan.SeqScanPlan scan -> executeSelect(scan, scan.table().schema());
            case PhysicalPlan.FilterPlan filter -> executeSelect(filter, extractOutputSchema(filter));
            case PhysicalPlan.ProjectPlan project -> executeSelect(project, project.outputSchema());
        };
    }

    private QueryResult executeSelect(PhysicalPlan plan, Schema outputSchema) throws IOException {
        Operator root = buildRowOperator(plan);
        List<OperatorRow> rows = drainOperator(root);
        List<Tuple> tuples = new ArrayList<>(rows.size());
        for (OperatorRow row : rows) {
            tuples.add(row.tuple());
        }
        return new QueryResult(outputSchema, tuples);
    }

    static Operator buildRowOperator(PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalPlan.SeqScanPlan scan -> new SeqScanOperator(scan.table().tableHeap());
            case PhysicalPlan.FilterPlan filter ->
                    new FilterOperator(buildRowOperator(filter.child()), filter.predicate());
            case PhysicalPlan.ProjectPlan project ->
                    new ProjectOperator(buildRowOperator(project.child()), project.outputSchema(), project.projections());
            default -> throw new IllegalArgumentException("Physical plan does not produce rows: " + plan);
        };
    }

    /**
     * Opens, drains, and closes {@code operator}, guaranteeing cleanup even when {@code open()},
     * {@code next()}, or expression evaluation throws, and preserving the primary exception.
     */
    static List<OperatorRow> drainOperator(Operator operator) throws IOException {
        List<OperatorRow> rows = new ArrayList<>();
        Throwable primary = null;
        try {
            operator.open();
            OperatorRow row;
            while ((row = operator.next()) != null) {
                rows.add(row);
            }
            return rows;
        } catch (Throwable ex) {
            primary = ex;
            throw ex;
        } finally {
            try {
                operator.close();
            } catch (Throwable closeEx) {
                if (primary != null) {
                    primary.addSuppressed(closeEx);
                } else {
                    if (closeEx instanceof IOException ioEx) {
                        throw ioEx;
                    }
                    if (closeEx instanceof RuntimeException rtEx) {
                        throw rtEx;
                    }
                    if (closeEx instanceof Error err) {
                        throw err;
                    }
                    throw new IllegalStateException("Unexpected error closing operator", closeEx);
                }
            }
        }
    }

    private static Schema extractOutputSchema(PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalPlan.SeqScanPlan scan -> scan.table().schema();
            case PhysicalPlan.FilterPlan filter -> extractOutputSchema(filter.child());
            case PhysicalPlan.ProjectPlan project -> project.outputSchema();
            default -> throw new IllegalArgumentException("Plan has no output schema: " + plan);
        };
    }
}
