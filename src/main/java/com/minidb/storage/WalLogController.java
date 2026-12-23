package com.minidb.storage;

import java.io.IOException;

/**
 * The part of the Write-Ahead Log that {@link BufferPoolManager} needs in order to enforce
 * WAL-before-data, without {@code storage} depending on {@code tx}.
 *
 * <p>Implementations must not call back into the buffer pool or acquire page latches.
 */
public interface WalLogController {

    /**
     * Returns only once the log is durable through {@code targetLSN}.
     *
     * @throws IOException if durability cannot be established
     */
    void flushTo(long targetLSN) throws IOException;

    /**
     * Returns {@code true} if the log has failed in a way that makes durability claims unsafe.
     */
    boolean isUnusable();
}
