package com.minidb.tx;

import java.io.IOException;

/**
 * Compensates a single {@link LogRecordType#PAGE_WRITE} or {@link LogRecordType#PAGE_ALLOCATE}
 * record during rollback. Implementations must invoke {@code clrPublisher.publishClr(tx, record)}
 * under the target page's write latch before mutating page bytes in memory.
 */
@FunctionalInterface
public interface UndoRecordHandler {

    /**
     * Publishes a CLR via {@code clrPublisher} and applies the corresponding physical compensation,
     * returning the published CLR LSN.
     */
    long undoRecord(Transaction tx, LogRecord undoneRecord, ClrPublisher clrPublisher) throws IOException;
}
