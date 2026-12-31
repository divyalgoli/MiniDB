package com.minidb.gui.session;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.TableInfo;
import com.minidb.execution.Database;
import com.minidb.execution.ExecutionResult;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexManager;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionManager;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-threaded asynchronous session owning one {@link Database} instance.
 *
 * <p>All engine calls (opening, SQL execution, scripts, metadata inspection, transaction commands,
 * switching, and closing) execute on one dedicated worker thread so MiniDB's thread-bound
 * {@code ThreadLocal<Transaction>} contract holds across sequential GUI submissions.
 */
public final class DatabaseSession implements AutoCloseable {

    @FunctionalInterface
    interface ThrowingDbAction {
        void run(Database db) throws IOException;
    }

    private final ExecutorService worker;
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);
    private final Object shutdownLock = new Object();
    private final ThrowingDbAction rollbackAction;
    private final ThrowingDbAction closeAction;

    // Guarded strictly by running only inside the single-thread executor `worker`.
    private Database currentDb;
    private Path currentPath;
    private CompletableFuture<Void> shutdownFuture;

    public DatabaseSession() {
        this(db -> db.execute("ROLLBACK;"), Database::close);
    }

    DatabaseSession(ThrowingDbAction rollbackAction, ThrowingDbAction closeAction) {
        this.rollbackAction = Objects.requireNonNull(rollbackAction, "rollbackAction must not be null");
        this.closeAction = Objects.requireNonNull(closeAction, "closeAction must not be null");
        this.worker = Executors.newSingleThreadExecutor(runnable -> {
            Thread t = new Thread(runnable, "minidb-studio-session");
            t.setDaemon(true);
            return t;
        });
    }

    public CompletableFuture<CatalogSnapshot.OpenResult> open(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path normalized = dbPath.toAbsolutePath().normalize();
        return submit(() -> openOnWorker(normalized));
    }

    /**
     * Safely creates and initializes a genuinely new database at {@code dbPath} after validating
     * that neither the target file nor its WAL/lock sidecars already exist.
     *
     * @param rollbackActiveTransaction if {@code true}, rolls back any active transaction on the
     *                                  currently open database before closing it; if {@code false},
     *                                  refuses while active
     */
    public CompletableFuture<CatalogSnapshot.OpenResult> createDatabase(
            Path dbPath,
            boolean rollbackActiveTransaction
    ) {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path normalized = dbPath.toAbsolutePath().normalize();
        return submit(() -> {
            validateNewDatabaseTarget(normalized);
            closeCurrentDatabaseOnWorker(rollbackActiveTransaction);
            return openOnWorker(normalized);
        });
    }

    /**
     * Safely switches to {@code dbPath} by closing any open database first.
     *
     * @param rollbackActiveTransaction if {@code true}, rolls back an open active transaction before
     *                                  closing; if {@code false}, refuses to switch while active
     */
    public CompletableFuture<CatalogSnapshot.OpenResult> switchDatabase(
            Path dbPath,
            boolean rollbackActiveTransaction
    ) {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path normalized = dbPath.toAbsolutePath().normalize();
        return submit(() -> {
            closeCurrentDatabaseOnWorker(rollbackActiveTransaction);
            return openOnWorker(normalized);
        });
    }

    public CompletableFuture<Void> closeDatabase() {
        return closeDatabase(false);
    }

    public CompletableFuture<Void> closeDatabase(boolean rollbackActiveTransaction) {
        return submit(() -> {
            closeCurrentDatabaseOnWorker(rollbackActiveTransaction);
            return null;
        });
    }

    public CompletableFuture<StatementOutcome> execute(String sql) {
        Objects.requireNonNull(sql, "sql must not be null");
        return submit(() -> {
            Database db = requireOpenDb();
            long start = System.nanoTime();
            ExecutionResult res = db.execute(sql);
            return StatementOutcome.fromExecutionResult(res, System.nanoTime() - start);
        });
    }

    /**
     * Executes one SQL statement and returns a {@link ScriptExecutionReport} carrying any
     * completed outcome, failure, refreshed catalog/transaction snapshot, and elapsed time.
     */
    public CompletableFuture<ScriptExecutionReport> executeStatementReport(String sql) {
        Objects.requireNonNull(sql, "sql must not be null");
        return submit(() -> {
            List<StatementOutcome> outcomes = new ArrayList<>(1);
            long start = System.nanoTime();
            Throwable failure = null;
            try {
                Database db = requireOpenDb();
                ExecutionResult res = db.execute(sql);
                outcomes.add(StatementOutcome.fromExecutionResult(res, System.nanoTime() - start));
            } catch (Throwable ex) {
                failure = ex;
            }
            return new ScriptExecutionReport(
                    outcomes,
                    failure,
                    buildCatalogSnapshotOnWorker(),
                    System.nanoTime() - start
            );
        });
    }

    /**
     * Executes a SQL script statement by statement, returning all completed outcomes even if a
     * subsequent statement throws.
     */
    public CompletableFuture<ScriptExecutionReport> executeScript(String sqlScript) {
        Objects.requireNonNull(sqlScript, "sqlScript must not be null");
        return submit(() -> {
            Database db = requireOpenDb();
            List<StatementOutcome> outcomes = new ArrayList<>();
            long scriptStart = System.nanoTime();
            long[] stmtStart = {scriptStart};
            Throwable failure = null;
            try {
                db.executeScript(sqlScript, res -> {
                    long now = System.nanoTime();
                    outcomes.add(StatementOutcome.fromExecutionResult(res, now - stmtStart[0]));
                    stmtStart[0] = now;
                });
            } catch (Throwable ex) {
                failure = ex;
            }
            return new ScriptExecutionReport(
                    outcomes,
                    failure,
                    buildCatalogSnapshotOnWorker(),
                    System.nanoTime() - scriptStart
            );
        });
    }

    public CompletableFuture<CatalogSnapshot> rollbackTransaction() {
        return submit(() -> {
            Database db = requireOpenDb();
            TransactionManager txManager = db.getTransactionManager();
            if (txManager != null && txManager.currentTransaction().isPresent() && !txManager.isFailStop()) {
                db.execute("ROLLBACK;");
            }
            return buildCatalogSnapshotOnWorker();
        });
    }

    public CompletableFuture<CatalogSnapshot> refreshMetadata() {
        return submit(this::buildCatalogSnapshotOnWorker);
    }

    public CompletableFuture<CatalogSnapshot.TransactionStatusSnapshot> getTransactionStatus() {
        return submit(this::buildTxStatusOnWorker);
    }

    public boolean isShutdown() {
        return shutdownRequested.get();
    }

    /**
     * Closes the active database (never implicitly committing active transactions) and terminates
     * the dedicated session worker thread.
     */
    public CompletableFuture<Void> shutdown(boolean rollbackActiveTransaction) {
        synchronized (shutdownLock) {
            if (shutdownFuture != null) {
                return shutdownFuture;
            }
            shutdownRequested.set(true);
            CompletableFuture<Void> future = new CompletableFuture<>();
            this.shutdownFuture = future;
            try {
                worker.execute(() -> {
                    try {
                        closeCurrentDatabaseOnWorker(rollbackActiveTransaction);
                        future.complete(null);
                    } catch (Throwable ex) {
                        future.completeExceptionally(ex);
                    } finally {
                        worker.shutdown();
                    }
                });
            } catch (RuntimeException ex) {
                worker.shutdown();
                future.completeExceptionally(ex);
            }
            return future;
        }
    }

    @Override
    public void close() throws IOException {
        try {
            shutdown(true).join();
            if (!worker.isTerminated()) {
                worker.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (CompletionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof IOException ioEx) {
                throw ioEx;
            }
            if (cause instanceof RuntimeException rtEx) {
                throw rtEx;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException("Failed closing DatabaseSession", cause);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for DatabaseSession shutdown", ex);
        }
    }

    @FunctionalInterface
    private interface WorkerTask<T> {
        T run() throws Exception;
    }

    private <T> CompletableFuture<T> submit(WorkerTask<T> task) {
        if (shutdownRequested.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("DatabaseSession is shut down"));
        }
        CompletableFuture<T> future = new CompletableFuture<>();
        try {
            worker.execute(() -> {
                try {
                    future.complete(task.run());
                } catch (Throwable ex) {
                    future.completeExceptionally(ex);
                }
            });
        } catch (RuntimeException ex) {
            future.completeExceptionally(new IllegalStateException("DatabaseSession is shut down", ex));
        }
        return future;
    }

    private static void validateNewDatabaseTarget(Path dbPath) throws IOException {
        Path fileName = dbPath.getFileName();
        if (fileName == null || fileName.toString().isBlank()) {
            throw new IllegalArgumentException("Invalid database file path: " + dbPath);
        }
        Path parent = dbPath.getParent();
        if (parent == null || !Files.exists(parent) || !Files.isDirectory(parent)) {
            throw new IOException("Target directory does not exist: " + parent);
        }
        if (Files.exists(dbPath)) {
            throw new FileAlreadyExistsException(dbPath.toString(), null, "Database file already exists");
        }
        Path walPath = com.minidb.tx.LogManager.walPathForDatabase(dbPath);
        if (Files.exists(walPath)) {
            throw new FileAlreadyExistsException(
                    walPath.toString(), null, "Existing WAL file found for target database");
        }
        Path lockPath = dbPath.resolveSibling(fileName + ".lock");
        if (Files.exists(lockPath)) {
            throw new FileAlreadyExistsException(
                    lockPath.toString(), null, "Existing lock file found for target database");
        }
    }

    private CatalogSnapshot.OpenResult openOnWorker(Path dbPath) throws IOException {
        if (currentDb != null && !currentDb.isClosed()) {
            throw new IllegalStateException("A database is already open: " + currentPath);
        }
        Database opened = Database.open(dbPath);
        this.currentDb = opened;
        this.currentPath = dbPath;
        RecoveryResult recovery = opened.getRecoveryResult();
        return new CatalogSnapshot.OpenResult(dbPath, recovery, buildCatalogSnapshotOnWorker());
    }

    private void closeCurrentDatabaseOnWorker(boolean rollbackActiveTransaction) throws IOException {
        if (currentDb == null || currentDb.isClosed()) {
            currentDb = null;
            currentPath = null;
            return;
        }
        TransactionManager txManager = currentDb.getTransactionManager();
        Throwable rollbackFailure = null;
        if (txManager != null && !txManager.isFailStop() && txManager.currentTransaction().isPresent()) {
            if (!rollbackActiveTransaction) {
                throw new IllegalStateException(
                        "Cannot close database while an active transaction exists; roll back first"
                );
            }
            try {
                rollbackAction.run(currentDb);
            } catch (Throwable ex) {
                rollbackFailure = ex;
            }
        }
        try {
            closeAction.run(currentDb);
            if (currentDb.isClosed()) {
                currentDb = null;
                currentPath = null;
            } else {
                IllegalStateException stillOpen = new IllegalStateException(
                        "Database remained open after close attempt: " + currentPath
                );
                if (rollbackFailure != null) {
                    rollbackFailure.addSuppressed(stillOpen);
                } else {
                    throw stillOpen;
                }
            }
        } catch (Throwable closeEx) {
            if (currentDb.isClosed()) {
                currentDb = null;
                currentPath = null;
            }
            if (rollbackFailure != null) {
                rollbackFailure.addSuppressed(closeEx);
            } else {
                rethrow(closeEx);
            }
        }
        if (rollbackFailure != null) {
            rethrow(rollbackFailure);
        }
    }

    private static void rethrow(Throwable ex) throws IOException {
        if (ex instanceof IOException ioEx) {
            throw ioEx;
        }
        if (ex instanceof RuntimeException rtEx) {
            throw rtEx;
        }
        if (ex instanceof Error err) {
            throw err;
        }
        throw new IOException("Database operation failed", ex);
    }

    private Database requireOpenDb() {
        if (currentDb == null || currentDb.isClosed()) {
            throw new IllegalStateException("No database is currently open");
        }
        return currentDb;
    }

    private CatalogSnapshot.TransactionStatusSnapshot buildTxStatusOnWorker() {
        if (currentDb == null || currentDb.isClosed()) {
            return CatalogSnapshot.TransactionStatusSnapshot.NONE;
        }
        TransactionManager txManager = currentDb.getTransactionManager();
        if (txManager == null) {
            return CatalogSnapshot.TransactionStatusSnapshot.NONE;
        }
        boolean failStop = txManager.isFailStop();
        Transaction tx = txManager.currentTransaction().orElse(null);
        if (tx == null) {
            return new CatalogSnapshot.TransactionStatusSnapshot(false, -1L, null, false, failStop);
        }
        return new CatalogSnapshot.TransactionStatusSnapshot(
                true,
                tx.getId().value(),
                tx.getState(),
                tx.isExplicit(),
                failStop
        );
    }

    private CatalogSnapshot buildCatalogSnapshotOnWorker() {
        if (currentDb == null || currentDb.isClosed()) {
            return CatalogSnapshot.closed();
        }
        CatalogSnapshot.TransactionStatusSnapshot txStatus = buildTxStatusOnWorker();
        Catalog catalog = currentDb.getCatalog();
        IndexManager indexManager = currentDb.getIndexManager();
        if (catalog.isUnusable() || indexManager.isUnusable() || txStatus.failStop()) {
            return new CatalogSnapshot(true, currentPath, List.of(), txStatus, true);
        }

        List<TableInfo> tables = new ArrayList<>(currentDb.listTables());
        tables.sort(Comparator.comparing(TableInfo::name, String.CASE_INSENSITIVE_ORDER));

        List<CatalogSnapshot.TableSnapshot> tableSnapshots = new ArrayList<>(tables.size());
        for (TableInfo table : tables) {
            List<CatalogSnapshot.ColumnSnapshot> colSnaps = new ArrayList<>(table.schema().getColumnCount());
            for (Column col : table.schema().getColumns()) {
                colSnaps.add(new CatalogSnapshot.ColumnSnapshot(
                        col.name(), col.type(), col.maxLength(), col.nullable()));
            }

            boolean indexesConsistent = !indexManager.isTableInconsistent(table.tableId());
            List<CatalogSnapshot.IndexSnapshot> indexSnaps = new ArrayList<>();
            if (indexesConsistent) {
                List<IndexInfo> indexes = new ArrayList<>(indexManager.getUsableIndexesForTable(table.tableId()));
                indexes.sort(Comparator.comparing(IndexInfo::name, String.CASE_INSENSITIVE_ORDER));
                for (IndexInfo idx : indexes) {
                    String colName = table.schema().getColumn(idx.columnIndex()).name();
                    indexSnaps.add(new CatalogSnapshot.IndexSnapshot(
                            idx.name(),
                            idx.columnIndex(),
                            colName,
                            idx.keyType(),
                            idx.rootPageId(),
                            idx.isUsable()
                    ));
                }
            }
            tableSnapshots.add(new CatalogSnapshot.TableSnapshot(
                    table.tableId(), table.name(), colSnaps, indexSnaps, indexesConsistent));
        }

        return new CatalogSnapshot(true, currentPath, tableSnapshots, txStatus, false);
    }
}
