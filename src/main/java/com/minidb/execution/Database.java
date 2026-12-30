package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.TableInfo;
import com.minidb.index.IndexManager;
import com.minidb.planner.PhysicalPlan;
import com.minidb.planner.Planner;
import com.minidb.sql.Parser;
import com.minidb.sql.Statement;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.tx.LockManager;
import com.minidb.tx.LogManager;
import com.minidb.tx.RecoveryManager;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TxRuntime;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * High-level embedded SQL database facade wiring {@link DiskManager}, {@link BufferPoolManager},
 * {@link Catalog}, {@link IndexManager}, {@link Parser}, {@link Planner}, and {@link ExecutionEngine}.
 */
public final class Database implements AutoCloseable {

    public static final int DEFAULT_BUFFER_POOL_SIZE = 64;

    private final DiskManager diskManager;
    private final LogManager logManager;
    private final BufferPoolManager bufferPoolManager;
    private final TxRuntime txRuntime;
    private final Catalog catalog;
    private final IndexManager indexManager;
    private final RecoveryResult recoveryResult;
    private final Planner planner;
    private final ExecutionEngine executionEngine;

    private boolean closed = false;

    Database(DiskManager diskManager, BufferPoolManager bufferPoolManager, Catalog catalog) {
        this(diskManager, null, bufferPoolManager, catalog.getTxRuntime(), catalog,
                openIndexManagerUnchecked(catalog), null);
    }

    Database(
            DiskManager diskManager,
            BufferPoolManager bufferPoolManager,
            Catalog catalog,
            IndexManager indexManager
    ) {
        this(diskManager, null, bufferPoolManager, catalog.getTxRuntime(), catalog, indexManager, null);
    }

    Database(
            DiskManager diskManager,
            LogManager logManager,
            BufferPoolManager bufferPoolManager,
            TxRuntime txRuntime,
            Catalog catalog,
            IndexManager indexManager,
            RecoveryResult recoveryResult
    ) {
        this.diskManager = Objects.requireNonNull(diskManager, "diskManager must not be null");
        this.logManager = logManager;
        this.bufferPoolManager = Objects.requireNonNull(bufferPoolManager, "bufferPoolManager must not be null");
        this.txRuntime = txRuntime;
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
        this.indexManager = Objects.requireNonNull(indexManager, "indexManager must not be null");
        this.recoveryResult = recoveryResult;
        this.planner = new Planner();
        this.executionEngine = new ExecutionEngine(catalog, indexManager);
    }

    private static IndexManager openIndexManagerUnchecked(Catalog catalog) {
        try {
            return IndexManager.open(catalog);
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to initialize IndexManager", ex);
        }
    }

    public static Database open(Path dbPath) throws IOException {
        return open(dbPath, DEFAULT_BUFFER_POOL_SIZE);
    }

    public static Database open(Path dbPath, int bufferPoolSize) throws IOException {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        DiskManager dm = new DiskManager(dbPath);
        LogManager lm = null;
        BufferPoolManager bpm = null;
        IndexManager idxMgr = null;
        try {
            lm = LogManager.open(LogManager.walPathForDatabase(dbPath));
            bpm = new BufferPoolManager(bufferPoolSize, dm, lm);
            RecoveryResult recovery = RecoveryManager.recover(dm, bpm, lm);
            TxRuntime txRuntime = TxRuntime.create(lm, new LockManager(), bpm, recovery.nextTxnId());
            Catalog catalog = Catalog.open(bpm, dm, txRuntime);
            idxMgr = IndexManager.open(catalog);
            return new Database(dm, lm, bpm, txRuntime, catalog, idxMgr, recovery);
        } catch (IOException | RuntimeException | Error ex) {
            if (idxMgr != null) {
                try {
                    idxMgr.close();
                } catch (RuntimeException | Error closeEx) {
                    ex.addSuppressed(closeEx);
                }
            }
            if (bpm != null) {
                try {
                    bpm.close();
                } catch (IOException | RuntimeException | Error closeEx) {
                    ex.addSuppressed(closeEx);
                    try {
                        bpm.closeDiscardingDirtyOnFailStop();
                    } catch (RuntimeException | Error discardEx) {
                        ex.addSuppressed(discardEx);
                    }
                }
            }
            if (lm != null) {
                try {
                    lm.close();
                } catch (IOException | RuntimeException | Error closeEx) {
                    ex.addSuppressed(closeEx);
                }
            }
            try {
                dm.close();
            } catch (IOException | RuntimeException | Error closeEx) {
                ex.addSuppressed(closeEx);
            }
            throw ex;
        }
    }

    public ExecutionResult execute(String sql) throws IOException {
        ensureOpen();
        Statement stmt = Parser.parseStatement(sql);
        PhysicalPlan plan = planner.plan(stmt, catalog, indexManager);
        return executionEngine.execute(plan);
    }

    public List<ExecutionResult> executeScript(String sqlScript) throws IOException {
        List<ExecutionResult> results = new ArrayList<>();
        executeScript(sqlScript, results::add);
        return results;
    }

    /**
     * Executes a script, handing each result to {@code onResult} as soon as its statement
     * completes, so that results of earlier statements survive a later failure. The whole
     * script is parsed first: a syntax error executes nothing.
     */
    public void executeScript(String sqlScript, Consumer<? super ExecutionResult> onResult) throws IOException {
        Objects.requireNonNull(onResult, "onResult must not be null");
        ensureOpen();
        for (Statement stmt : Parser.parseScript(sqlScript)) {
            PhysicalPlan plan = planner.plan(stmt, catalog, indexManager);
            onResult.accept(executionEngine.execute(plan));
        }
    }

    public PhysicalPlan plan(String sql) {
        ensureOpen();
        Statement stmt = Parser.parseStatement(sql);
        return planner.plan(stmt, catalog, indexManager);
    }

    public Catalog getCatalog() {
        ensureOpen();
        return catalog;
    }

    public IndexManager getIndexManager() {
        ensureOpen();
        return indexManager;
    }

    public TransactionManager getTransactionManager() {
        ensureOpen();
        return txRuntime == null ? null : txRuntime.manager();
    }

    public RecoveryResult getRecoveryResult() {
        ensureOpen();
        return recoveryResult;
    }

    public List<TableInfo> listTables() {
        ensureOpen();
        return catalog.listTables();
    }

    public Optional<TableInfo> getTable(String name) {
        ensureOpen();
        return catalog.getTable(name);
    }

    public boolean isClosed() {
        return closed;
    }

    /**
     * Enforces transaction shutdown gating (refusing normal closure with active transactions),
     * flushes and closes {@link BufferPoolManager}, closes {@link IndexManager}, closes
     * {@link LogManager}, and closes {@link DiskManager} last. Preserves retryability on transient
     * flush failures and discards dirty frames during fail-stop teardown. Idempotent once closed.
     */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        boolean failStop = txRuntime != null && txRuntime.manager().beginShutdown();
        if (failStop) {
            closeOnFailStop();
            return;
        }

        try {
            bufferPoolManager.close();
            indexManager.close();
            if (logManager != null) {
                logManager.close();
            }
            diskManager.close();
            closed = true;
        } catch (IOException | RuntimeException | Error ex) {
            if (txRuntime != null) {
                txRuntime.manager().cancelShutdown();
            }
            throw ex;
        }
    }

    private void closeOnFailStop() throws IOException {
        txRuntime.manager().enterFailStopShutdown();
        Throwable primary = null;
        try {
            indexManager.close();
        } catch (RuntimeException | Error ex) {
            primary = ex;
        }
        try {
            bufferPoolManager.closeDiscardingDirtyOnFailStop();
        } catch (RuntimeException | Error ex) {
            primary = recordTeardownError(primary, ex);
        }
        if (logManager != null) {
            try {
                logManager.close();
            } catch (IOException | RuntimeException | Error ex) {
                primary = recordTeardownError(primary, ex);
            }
        }
        try {
            diskManager.close();
        } catch (IOException | RuntimeException | Error ex) {
            primary = recordTeardownError(primary, ex);
        }
        closed = true;
        if (primary instanceof IOException ioEx) {
            throw ioEx;
        }
        if (primary instanceof RuntimeException rtEx) {
            throw rtEx;
        }
        if (primary instanceof Error err) {
            throw err;
        }
    }

    private static Throwable recordTeardownError(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        primary.addSuppressed(next);
        return primary;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Database is closed");
        }
    }
}
