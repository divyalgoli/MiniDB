package com.minidb.common;

/**
 * Global engine-wide constants shared across storage and higher layers.
 */
public final class Constants {

    /**
     * Fixed size of every disk page in bytes (4 KiB).
     */
    public static final int PAGE_SIZE = 4096;

    /**
     * Sentinel value representing an uninitialized or invalid page identifier.
     */
    public static final int INVALID_PAGE_ID = -1;

    /**
     * Sentinel value representing "no log sequence number".
     */
    public static final long INVALID_LSN = 0L;

    private Constants() {
    }
}
