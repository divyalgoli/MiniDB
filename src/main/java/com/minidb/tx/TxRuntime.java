package com.minidb.tx;

import com.minidb.storage.BufferPoolManager;

import java.util.Objects;

/**
 * A {@link TransactionManager} with physical undo and its {@link TxPageMutator}, wired to one
 * {@link LogManager} and one strict WAL-enforced buffer pool. The caller keeps ownership of the
 * log and pool.
 *
 * <p><strong>Create exactly one runtime per {@link LogManager}.</strong> This is not enforced. Two
 * runtimes would issue duplicate transaction IDs into one log and would have separate checkpoint
 * barriers and fail-stop states.
 */
public final class TxRuntime {

    private final TransactionManager manager;
    private final TxPageMutator mutator;

    private TxRuntime(TransactionManager manager, TxPageMutator mutator) {
        this.manager = manager;
        this.mutator = mutator;
    }

    /**
     * @param initialNextTxnId first transaction ID to assign
     * @throws IllegalStateException    if the pool does not use {@code log} or is not WAL-enforced
     *                                  (legacy, or bootstrap not yet completed)
     * @throws IllegalArgumentException if {@code initialNextTxnId} is below 1
     */
    public static TxRuntime create(
            LogManager log, LockManager locks, BufferPoolManager pool, long initialNextTxnId) {
        Objects.requireNonNull(log, "log must not be null");
        Objects.requireNonNull(locks, "locks must not be null");
        Objects.requireNonNull(pool, "pool must not be null");
        if (pool.getWalController() != log) {
            throw new IllegalStateException("Buffer pool and runtime must share one LogManager");
        }
        if (!pool.isWalEnforced()) {
            throw new IllegalStateException("A transaction runtime requires a WAL-enforced buffer pool");
        }
        TransactionManager manager = new TransactionManager(
                log, locks, initialNextTxnId, new PhysicalUndoHandler(pool, log));
        return new TxRuntime(manager, new TxPageMutator(manager, pool));
    }

    public TransactionManager manager() {
        return manager;
    }

    public TxPageMutator mutator() {
        return mutator;
    }
}
