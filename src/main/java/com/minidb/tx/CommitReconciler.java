package com.minidb.tx;

import java.io.IOException;

/**
 * Reconciles cached in-memory storage or index metadata structures after a transaction's
 * {@code COMMIT} is durable in the WAL and before Strict 2PL locks are released.
 */
@FunctionalInterface
public interface CommitReconciler {

    /**
     * Finalizes in-memory state after durable {@code COMMIT}. Invoked at most once per committed
     * transaction, after releasing {@code checkpointBarrier} and while Strict 2PL locks remain held.
     */
    void reconcileAfterCommit(Transaction tx) throws IOException;
}
