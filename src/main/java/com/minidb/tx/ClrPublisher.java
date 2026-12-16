package com.minidb.tx;

import java.io.IOException;

/**
 * Callback provided by {@link TransactionManager} to {@link UndoRecordHandler} so WAL CLR
 * publication occurs before in-memory page restoration while {@link TransactionManager} retains
 * sole ownership of advancing {@code tx.lastLSN}.
 */
@FunctionalInterface
public interface ClrPublisher {

    /**
     * Publishes a CLR compensating {@code undoneRecord}, advances {@code tx.lastLSN}, and returns
     * the published CLR LSN.
     */
    long publishClr(Transaction tx, LogRecord undoneRecord) throws IOException;
}
