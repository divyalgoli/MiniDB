package com.minidb.tx;

import java.io.IOException;

/**
 * Reconciles cached in-memory storage or metadata structures after WAL undo restores page bytes.
 */
@FunctionalInterface
public interface RollbackReconciler {

    /**
     * Refreshes in-memory metadata after a rollback completes. Invoked after releasing
     * {@code checkpointBarrier} and before releasing Strict 2PL locks on a full rollback.
     *
     * @param tx           the transaction that rolled back or partially rolled back
     * @param fullRollback {@code true} for full abort/rollback, {@code false} for {@code rollbackTo}
     */
    void reconcileAfterRollback(Transaction tx, boolean fullRollback) throws IOException;
}
