package com.minidb.storage;

/**
 * Thrown when the {@link BufferPoolManager} cannot satisfy a page fetch or allocation
 * because every frame in the pool is currently pinned.
 */
public class BufferPoolFullException extends RuntimeException {

    /**
     * Creates an exception explaining that all buffer frames are pinned.
     *
     * @param message detail message
     */
    public BufferPoolFullException(String message) {
        super(message);
    }
}
