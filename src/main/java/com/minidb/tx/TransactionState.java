package com.minidb.tx;

/**
 * Lifecycle states of a MiniDB {@link Transaction}.
 */
public enum TransactionState {
    ACTIVE,
    ROLLING_BACK,
    COMMITTED,
    IN_DOUBT,
    ABORTED,
    ABORT_FAILED
}
