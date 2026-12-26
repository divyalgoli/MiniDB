package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Tuple;
import com.minidb.index.IndexManager;
import com.minidb.planner.PhysicalPlan;
import com.minidb.tx.LockResource;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionException;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TxRuntime;
import com.minidb.tx.TxStatementCoordinator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Executes {@link PhysicalPlan} trees, dispatching {@code SELECT} plans through Volcano
 * {@link Operator} pipelines and DML/DDL/transaction-control plans through {@link TxStatementCoordinator}
 * and {@link TransactionManager}.
 */
public final class ExecutionEngine {

    private final Catalog catalog;
    private final IndexManager indexManager;
    private final TxRuntime txRuntime;

    public ExecutionEngine(Catalog catalog) {
        this(catalog, null);
    }

    public ExecutionEngine(Catalog catalog, IndexManager indexManager) {
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
        this.indexManager = indexManager;
        this.txRuntime = catalog.getTxRuntime();
    }

    public ExecutionResult execute(PhysicalPlan plan) throws IOException {
        Objects.requireNonNull(plan, "plan must not be null");
        return switch (plan) {
            case PhysicalPlan.BeginTxPlan ignored -> {
                requireTxManager().begin(true);
                yield new DdlResult("Transaction begun.");
            }
            case PhysicalPlan.CommitTxPlan ignored -> {
                TransactionManager txManager = requireTxManager();
                Transaction tx = requireExplicitActiveTx(txManager);
                txManager.commit(tx);
                yield new DdlResult("Transaction committed.");
            }
            case PhysicalPlan.RollbackTxPlan ignored -> {
                TransactionManager txManager = requireTxManager();
                Transaction tx = requireExplicitActiveTx(txManager);
                txManager.rollback(tx);
                yield new DdlResult("Transaction rolled back.");
            }
            case PhysicalPlan.SavepointPlan sp -> {
                TransactionManager txManager = requireTxManager();
                Transaction tx = requireExplicitActiveTx(txManager);
                tx.createSavepoint(sp.name());
                yield new DdlResult("Savepoint '" + sp.name() + "' created.");
            }
            case PhysicalPlan.RollbackToSavepointPlan sp -> {
                TransactionManager txManager = requireTxManager();
                Transaction tx = requireExplicitActiveTx(txManager);
                long targetLsn = tx.getSavepointLsn(sp.name());
                txManager.rollbackTo(tx, targetLsn);
                tx.retainSavepointsThrough(sp.name());
                yield new DdlResult("Rolled back to savepoint '" + sp.name() + "'.");
            }
            case PhysicalPlan.ReleaseSavepointPlan sp -> {
                TransactionManager txManager = requireTxManager();
                Transaction tx = requireExplicitActiveTx(txManager);
                tx.releaseSavepoint(sp.name());
                yield new DdlResult("Savepoint '" + sp.name() + "' released.");
            }
            case PhysicalPlan.CreateTablePlan create -> new CreateTableExecutor(create, catalog).execute();
            case PhysicalPlan.CreateIndexPlan createIndex -> {
                if (indexManager == null) {
                    throw new IllegalStateException("IndexManager is required for CREATE INDEX");
                }
                yield new CreateIndexExecutor(createIndex, indexManager).execute();
            }
            case PhysicalPlan.InsertPlan insert -> executeWrite(
                    insert.table().tableId(),
                    () -> new InsertExecutor(insert, indexManager).execute()
            );
            case PhysicalPlan.UpdatePlan update -> executeWrite(
                    update.table().tableId(),
                    () -> {
                        if (indexManager != null) {
                            indexManager.ensureTableConsistent(update.table().tableId());
                        }
                        return new UpdateExecutor(update, buildRowOperator(update.child()), indexManager).execute();
                    }
            );
            case PhysicalPlan.DeletePlan delete -> executeWrite(
                    delete.table().tableId(),
                    () -> {
                        if (indexManager != null) {
                            indexManager.ensureTableConsistent(delete.table().tableId());
                        }
                        return new DeleteExecutor(delete, buildRowOperator(delete.child()), indexManager).execute();
                    }
            );
            case PhysicalPlan.SeqScanPlan scan -> executeRead(scan, scan.table().tableId(), scan.table().schema());
            case PhysicalPlan.IndexScanPlan idxScan ->
                    executeRead(idxScan, idxScan.table().tableId(), idxScan.table().schema());
            case PhysicalPlan.FilterPlan filter ->
                    executeRead(filter, extractSourceTable(filter).tableId(), extractOutputSchema(filter));
            case PhysicalPlan.ProjectPlan project ->
                    executeRead(project, extractSourceTable(project).tableId(), project.outputSchema());
        };
    }

    private interface IoAction<T> {
        T run() throws IOException;
    }

    private TransactionManager requireTxManager() {
        if (txRuntime == null) {
            throw new IllegalStateException("SQL transaction statements require a WAL-backed database");
        }
        return txRuntime.manager();
    }

    private static Transaction requireExplicitActiveTx(TransactionManager txManager) {
        Transaction tx = txManager.requireActiveTransaction();
        if (!tx.isExplicit()) {
            throw new TransactionException("Current transaction is not an explicit SQL transaction");
        }
        return tx;
    }

    private ExecutionResult executeWrite(int tableId, IoAction<ExecutionResult> action) throws IOException {
        return TxStatementCoordinator.executeWrite(
                txRuntime,
                LockResource.table(tableId),
                catalog.getTableStatementLock(tableId),
                action::run
        );
    }

    private QueryResult executeRead(PhysicalPlan plan, int tableId, Schema outputSchema) throws IOException {
        return TxStatementCoordinator.executeRead(
                txRuntime,
                LockResource.table(tableId),
                catalog.getTableStatementLock(tableId),
                () -> {
                    if (indexManager != null) {
                        indexManager.ensureTableConsistent(tableId);
                    }
                    return executeSelect(plan, outputSchema);
                }
        );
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
            case PhysicalPlan.IndexScanPlan idxScan ->
                    new IndexScanOperator(idxScan.table().tableHeap(), idxScan.index().tree(), idxScan.range());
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

    private static TableInfo extractSourceTable(PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalPlan.SeqScanPlan scan -> scan.table();
            case PhysicalPlan.IndexScanPlan idxScan -> idxScan.table();
            case PhysicalPlan.FilterPlan filter -> extractSourceTable(filter.child());
            case PhysicalPlan.ProjectPlan project -> extractSourceTable(project.child());
            default -> throw new IllegalArgumentException("Plan has no source table: " + plan);
        };
    }

    private static Schema extractOutputSchema(PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalPlan.SeqScanPlan scan -> scan.table().schema();
            case PhysicalPlan.IndexScanPlan idxScan -> idxScan.table().schema();
            case PhysicalPlan.FilterPlan filter -> extractOutputSchema(filter.child());
            case PhysicalPlan.ProjectPlan project -> project.outputSchema();
            default -> throw new IllegalArgumentException("Plan has no output schema: " + plan);
        };
    }
}
