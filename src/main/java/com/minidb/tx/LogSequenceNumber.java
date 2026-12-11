package com.minidb.tx;

/**
 * Constants and offset-mapping utilities for Write-Ahead Log Sequence Numbers (LSNs).
 *
 * <p>Valid LSNs represent cumulative byte positions starting at {@link #INITIAL_LSN} ({@value #INITIAL_LSN})
 * immediately after the two {@value com.minidb.common.Constants#PAGE_SIZE}-byte dual WAL header regions.
 */
public final class LogSequenceNumber {

    public static final long INVALID_LSN = 0L;

    public static final int HEADER_SLOT_SIZE = 40;
    public static final long HEADER_SLOT_0_OFFSET = 0L;
    public static final long HEADER_SLOT_1_OFFSET = 4096L;
    public static final long WAL_HEADER_REGION_SIZE = 8192L;
    public static final long INITIAL_LSN = WAL_HEADER_REGION_SIZE;

    private LogSequenceNumber() {
    }

    public static boolean isValid(long lsn) {
        return lsn >= INITIAL_LSN;
    }

    public static void requireValid(long lsn, String name) {
        if (lsn < INITIAL_LSN) {
            throw new IllegalArgumentException(
                    name + " must be >= " + INITIAL_LSN + ", got " + lsn
            );
        }
    }

    /**
     * Maps a logical LSN to its physical byte offset inside the active {@code .wal} file.
     */
    public static long fileOffsetFor(long lsn, long headerFirstLSN) {
        requireValid(headerFirstLSN, "headerFirstLSN");
        if (lsn < headerFirstLSN) {
            throw new IllegalArgumentException(
                    "lsn (" + lsn + ") precedes active WAL firstLSN (" + headerFirstLSN + ")"
            );
        }
        return Math.addExact(WAL_HEADER_REGION_SIZE, Math.subtractExact(lsn, headerFirstLSN));
    }
}
