package com.minidb.tx;

/**
 * Immutable summary returned after WAL analysis and crash recovery.
 *
 * @param firstLSN                active WAL {@code firstLSN}
 * @param preRecoveryNextLSN      WAL tail LSN observed before recovery writes began
 * @param redoStartLSN            inclusive starting LSN used for the redo pass
 * @param maxSeenTxnId            highest transaction ID seen in the WAL, or {@code 0} if empty
 * @param nextTxnId               next transaction ID safe to pass to {@link TxRuntime#create}
 *                                ({@link Long#MAX_VALUE} when {@code maxSeenTxnId == Long.MAX_VALUE - 1},
 *                                indicating no new transactions can be started without exhaustion)
 * @param totalRecordsScanned     number of WAL records validated during analysis
 * @param committedTransactions   count of committed transactions (with or without {@code TX_END})
 * @param rolledBackTransactions  count of uncommitted loser transactions requiring undo
 * @param redoneRecords           count of physical redo operations applied (zero after analysis-only)
 * @param undoneRecords           count of undo compensation operations applied (zero after analysis-only)
 * @param txEndRecordsAppended    count of {@code TX_END} records appended by recovery
 */
public record RecoveryResult(
        long firstLSN,
        long preRecoveryNextLSN,
        long redoStartLSN,
        long maxSeenTxnId,
        long nextTxnId,
        int totalRecordsScanned,
        int committedTransactions,
        int rolledBackTransactions,
        int redoneRecords,
        int undoneRecords,
        int txEndRecordsAppended
) {

    public RecoveryResult {
        LogSequenceNumber.requireValid(firstLSN, "firstLSN");
        LogSequenceNumber.requireValid(preRecoveryNextLSN, "preRecoveryNextLSN");
        if (preRecoveryNextLSN < firstLSN) {
            throw new IllegalArgumentException(
                    "preRecoveryNextLSN (" + preRecoveryNextLSN + ") must be >= firstLSN (" + firstLSN + ")"
            );
        }
        LogSequenceNumber.requireValid(redoStartLSN, "redoStartLSN");
        if (redoStartLSN < firstLSN || redoStartLSN > preRecoveryNextLSN) {
            throw new IllegalArgumentException(
                    "redoStartLSN (" + redoStartLSN + ") must be in [" + firstLSN + ", " + preRecoveryNextLSN + "]"
            );
        }
        if (maxSeenTxnId < 0L) {
            throw new IllegalArgumentException("maxSeenTxnId must be >= 0, got " + maxSeenTxnId);
        }
        long expectedNextTxnId = computeNextTxnId(maxSeenTxnId);
        if (nextTxnId != expectedNextTxnId) {
            throw new IllegalArgumentException(
                    "nextTxnId (" + nextTxnId + ") must equal computeNextTxnId(maxSeenTxnId) (" + expectedNextTxnId + ")"
            );
        }
        if (totalRecordsScanned < 0 || committedTransactions < 0 || rolledBackTransactions < 0
                || redoneRecords < 0 || undoneRecords < 0 || txEndRecordsAppended < 0) {
            throw new IllegalArgumentException("Recovery counts must be >= 0");
        }
    }

    /**
     * Computes the next safe transaction ID strictly greater than {@code maxSeenTxnId}.
     *
     * <p>{@link TransactionManager#begin} treats {@link Long#MAX_VALUE} as exhausted and never
     * allocates it. Therefore {@code Long.MAX_VALUE - 1} is the highest recoverable
     * {@code maxSeenTxnId} (returning {@link Long#MAX_VALUE} to prevent reuse while subsequent
     * {@code begin()} calls reject new work), and {@link Long#MAX_VALUE} itself is rejected so
     * transaction ID calculation never overflows or duplicates an ID.
     */
    public static long computeNextTxnId(long maxSeenTxnId) {
        if (maxSeenTxnId < 0L) {
            throw new IllegalArgumentException("maxSeenTxnId must be >= 0, got " + maxSeenTxnId);
        }
        if (maxSeenTxnId == 0L) {
            return 1L;
        }
        if (maxSeenTxnId == Long.MAX_VALUE) {
            throw new IllegalStateException(
                    "Transaction ID space exhausted: cannot compute nextTxnId past Long.MAX_VALUE"
            );
        }
        return Math.addExact(maxSeenTxnId, 1L);
    }
}
