package com.minidb.tx;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Reusable transaction and statement-lock coordinator for DML and read operations spanning both
 * table heaps and B+Tree indexes.
 *
 * <p><strong>Lock order:</strong> {@code LockManager (CATALOG -> TABLE)} is acquired before
 * {@code statementLock} and released (or retained under Strict 2PL) outside {@code statementLock}.
 * Independent callers must never acquire {@code IndexManager.indexLock} or {@code Catalog.catalogLock}
 * inside {@code statementLock}.
 */
public final class TxStatementCoordinator {

    @FunctionalInterface
    public interface StatementWork<R> {
        R run() throws IOException;
    }

    private TxStatementCoordinator() {
    }

    /**
     * Coordinates a mutating statement under {@code resource [X]} and {@code statementLock.writeLock()}.
     * In WAL mode, joins an active caller transaction (using a statement-level savepoint on failure)
     * or starts and commits an auto-commit transaction when none is bound.
     */
    public static <R> R executeWrite(
            TxRuntime txRuntime,
            LockResource resource,
            ReentrantReadWriteLock statementLock,
            StatementWork<R> work
    ) throws IOException {
        return execute(txRuntime, resource, statementLock, LockMode.EXCLUSIVE, work);
    }

    /**
     * Coordinates a read statement under {@code resource [S]} and {@code statementLock.readLock()}.
     */
    public static <R> R executeRead(
            TxRuntime txRuntime,
            LockResource resource,
            ReentrantReadWriteLock statementLock,
            StatementWork<R> work
    ) throws IOException {
        return execute(txRuntime, resource, statementLock, LockMode.SHARED, work);
    }

    private static <R> R execute(
            TxRuntime txRuntime,
            LockResource resource,
            ReentrantReadWriteLock statementLock,
            LockMode mode,
            StatementWork<R> work
    ) throws IOException {
        Objects.requireNonNull(statementLock, "statementLock must not be null");
        Objects.requireNonNull(work, "work must not be null");

        Lock inMemoryLock = mode == LockMode.EXCLUSIVE ? statementLock.writeLock() : statementLock.readLock();
        if (txRuntime == null) {
            inMemoryLock.lock();
            try {
                return work.run();
            } finally {
                inMemoryLock.unlock();
            }
        }

        Objects.requireNonNull(resource, "resource must not be null");
        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        try {
            LockMode held = txManager.getLockManager().getHeldMode(tx.getId(), resource).orElse(null);
            if (mode == LockMode.EXCLUSIVE) {
                if (held != LockMode.EXCLUSIVE) {
                    txManager.acquireExclusiveLock(tx, resource);
                }
            } else if (held == null) {
                txManager.acquireSharedLock(tx, resource);
            }

            R result;
            inMemoryLock.lock();
            txManager.beginDeferredStatementRollback();
            try {
                result = work.run();
            } finally {
                txManager.endDeferredStatementRollback();
                inMemoryLock.unlock();
            }

            if (ownedTx) {
                txManager.commit(tx);
            }
            return result;
        } catch (IOException | RuntimeException | Error ex) {
            rollbackOnFailure(txManager, tx, ownedTx, savepoint, ex);
            throw ex;
        }
    }

    private static void rollbackOnFailure(
            TransactionManager txManager,
            Transaction tx,
            boolean ownedTx,
            long savepoint,
            Throwable primary
    ) {
        if (ownedTx) {
            if (tx.getState() == TransactionState.ACTIVE && !txManager.isFailStop()) {
                try {
                    txManager.rollback(tx);
                } catch (Throwable rollbackEx) {
                    primary.addSuppressed(rollbackEx);
                }
            }
        } else if (tx.getState() == TransactionState.ACTIVE
                && !txManager.isFailStop()
                && tx.getLastLSN() > savepoint) {
            try {
                txManager.rollbackTo(tx, savepoint);
            } catch (Throwable rollbackEx) {
                primary.addSuppressed(rollbackEx);
            }
        }
    }
}
