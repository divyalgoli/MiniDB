package com.minidb.tx;

/**
 * Controls how storage structures behave when invoked outside an explicit SQL transaction.
 */
public enum DirectTxPolicy {
    /** Legacy non-WAL mode: mutate buffer pool pages directly without WAL transactions. */
    NONE,
    /** Transactional mode: wrap un-scoped direct mutations in an auto-commit WAL transaction. */
    AUTO_COMMIT
}
