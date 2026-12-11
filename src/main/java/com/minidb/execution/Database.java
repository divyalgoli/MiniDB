package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.TableInfo;
import com.minidb.planner.PhysicalPlan;
import com.minidb.planner.Planner;
import com.minidb.sql.Parser;
import com.minidb.sql.Statement;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * High-level embedded SQL database facade wiring {@link DiskManager}, {@link BufferPoolManager},
 * {@link Catalog}, {@link Parser}, {@link Planner}, and {@link ExecutionEngine}.
 */
public final class Database implements AutoCloseable {

    public static final int DEFAULT_BUFFER_POOL_SIZE = 64;

    private final DiskManager diskManager;
    private final BufferPoolManager bufferPoolManager;
    private final Catalog catalog;
    private final Planner planner;
    private final ExecutionEngine executionEngine;

    private boolean closed = false;

    Database(DiskManager diskManager, BufferPoolManager bufferPoolManager, Catalog catalog) {
        this.diskManager = Objects.requireNonNull(diskManager, "diskManager must not be null");
        this.bufferPoolManager = Objects.requireNonNull(bufferPoolManager, "bufferPoolManager must not be null");
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
        this.planner = new Planner();
        this.executionEngine = new ExecutionEngine(catalog);
    }

    public static Database open(Path dbPath) throws IOException {
        return open(dbPath, DEFAULT_BUFFER_POOL_SIZE);
    }

    public static Database open(Path dbPath, int bufferPoolSize) throws IOException {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        DiskManager dm = new DiskManager(dbPath);
        BufferPoolManager bpm = null;
        try {
            bpm = new BufferPoolManager(bufferPoolSize, dm);
            Catalog catalog = Catalog.open(bpm, dm);
            return new Database(dm, bpm, catalog);
        } catch (IOException | RuntimeException | Error ex) {
            if (bpm != null) {
                try {
                    bpm.close();
                } catch (IOException | RuntimeException closeEx) {
                    ex.addSuppressed(closeEx);
                }
            }
            try {
                dm.close();
            } catch (IOException | RuntimeException closeEx) {
                ex.addSuppressed(closeEx);
            }
            throw ex;
        }
    }

    public ExecutionResult execute(String sql) throws IOException {
        ensureOpen();
        Statement stmt = Parser.parseStatement(sql);
        PhysicalPlan plan = planner.plan(stmt, catalog);
        return executionEngine.execute(plan);
    }

    public List<ExecutionResult> executeScript(String sqlScript) throws IOException {
        ensureOpen();
        List<Statement> statements = Parser.parseScript(sqlScript);
        List<ExecutionResult> results = new ArrayList<>(statements.size());
        for (Statement stmt : statements) {
            PhysicalPlan plan = planner.plan(stmt, catalog);
            results.add(executionEngine.execute(plan));
        }
        return results;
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
     * Flushes and closes {@link BufferPoolManager} first, closing {@link DiskManager} only after
     * buffer pool closure succeeds so callers can retry on failure. Idempotent once closed.
     */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        bufferPoolManager.close();
        diskManager.close();
        closed = true;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Database is closed");
        }
    }
}
