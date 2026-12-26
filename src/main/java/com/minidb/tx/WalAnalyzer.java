package com.minidb.tx;

import com.minidb.common.Constants;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Streaming Write-Ahead Log analyzer for crash recovery.
 *
 * <p>Records are streamed via {@link LogManager#readRecord(long)} so {@code beforeImage} and
 * {@code afterImage} byte payloads are not retained across the scan (CLR validation temporarily reads
 * only the single target record on demand). In-memory usage grows linearly with retained WAL
 * transaction metadata for active/aborting transactions and is reclaimed for a transaction as soon
 * as it reaches {@link LogRecordType#TX_END}.
 */
final class WalAnalyzer {

    enum TxLifecycleStatus {
        ACTIVE,
        ABORTING,
        COMMITTED,
        ENDED
    }

    record TxUndoTarget(
            long txnId,
            long beginLSN,
            long lastLSN,
            long undoTargetLSN,
            boolean alreadyAborted
    ) {
    }

    record WinnerWithoutTxEnd(long txnId, long commitLSN) {
    }

    record Analysis(
            long firstLSN,
            long preRecoveryNextLSN,
            long redoStartLSN,
            long maxSeenTxnId,
            long nextTxnId,
            int totalRecordsScanned,
            int endedTransactionCount,
            int committedTransactionCount,
            List<WinnerWithoutTxEnd> winnersWithoutTxEnd,
            List<TxUndoTarget> losers,
            boolean hasLoggedAllocations,
            int firstTrackedAllocPageId,
            long expectedNextAllocPageId
    ) {
        RecoveryResult toAnalysisResult() {
            return new RecoveryResult(
                    firstLSN,
                    preRecoveryNextLSN,
                    redoStartLSN,
                    maxSeenTxnId,
                    nextTxnId,
                    totalRecordsScanned,
                    committedTransactionCount,
                    losers.size(),
                    0,
                    0,
                    0
            );
        }
    }

    private record ChainMeta(LogRecordType type, long prevLSN, long undoNextLSN) {
    }

    private static final class TxEntry {
        final long txnId;
        final long beginLSN;
        final Map<Long, ChainMeta> chain = new HashMap<>();
        TxLifecycleStatus status;
        long lastLSN;
        long liveUndoCursor;
        boolean alreadyAborted;

        TxEntry(long txnId, long beginLSN) {
            this.txnId = txnId;
            this.beginLSN = beginLSN;
            this.status = TxLifecycleStatus.ACTIVE;
            this.lastLSN = beginLSN;
            this.liveUndoCursor = beginLSN;
            this.alreadyAborted = false;
            this.chain.put(beginLSN, new ChainMeta(LogRecordType.BEGIN, LogSequenceNumber.INVALID_LSN, 0L));
        }
    }

    private static final class AllocationTracker {
        boolean firstAllocSeen;
        int firstAllocPageId;
        long expectedNextAllocPageId;
        int maxPreAllocWritePageId = -1;

        void onPageAllocate(LogRecord rec, int initialDiskPageCount) throws IOException {
            int pageId = rec.pageId();
            if (pageId < 0 || pageId != rec.prevPageCount()) {
                throw new IOException(
                        "Invalid PAGE_ALLOCATE at LSN " + rec.lsn()
                                + ": pageId=" + pageId + ", prevPageCount=" + rec.prevPageCount()
                );
            }
            if (!firstAllocSeen) {
                if (initialDiskPageCount < pageId) {
                    throw new IOException(
                            "Missing pre-allocation bootstrap pages at LSN " + rec.lsn()
                                    + ": initialDiskPageCount=" + initialDiskPageCount
                                    + " < first tracked PAGE_ALLOCATE prevPageCount=" + pageId
                    );
                }
                if (maxPreAllocWritePageId >= pageId) {
                    throw new IOException(
                            "PAGE_WRITE/CLR at pageId=" + maxPreAllocWritePageId
                                    + " precedes first tracked PAGE_ALLOCATE pageId=" + pageId
                                    + " at LSN " + rec.lsn()
                    );
                }
                firstAllocSeen = true;
                firstAllocPageId = pageId;
                expectedNextAllocPageId = (long) pageId + 1L;
                return;
            }
            if (pageId < expectedNextAllocPageId) {
                throw new IOException(
                        "Duplicate or out-of-order PAGE_ALLOCATE at LSN " + rec.lsn()
                                + ": pageId=" + pageId + ", expected=" + expectedNextAllocPageId
                );
            }
            if (pageId > expectedNextAllocPageId) {
                throw new IOException(
                        "Missing PAGE_ALLOCATE gap at LSN " + rec.lsn()
                                + ": pageId=" + pageId + ", expected=" + expectedNextAllocPageId
                );
            }
            expectedNextAllocPageId++;
        }

        void validateReferencedPage(LogRecord rec, int pageId, int initialDiskPageCount) throws IOException {
            if (pageId < 0) {
                throw new IOException("Negative pageId " + pageId + " at LSN " + rec.lsn());
            }
            if (!firstAllocSeen) {
                if (pageId >= initialDiskPageCount) {
                    throw new IOException(
                            rec.type() + " at LSN " + rec.lsn() + " references pageId=" + pageId
                                    + " >= initialDiskPageCount=" + initialDiskPageCount
                                    + " without a preceding PAGE_ALLOCATE"
                    );
                }
                if (pageId > maxPreAllocWritePageId) {
                    maxPreAllocWritePageId = pageId;
                }
                return;
            }
            if ((long) pageId >= expectedNextAllocPageId) {
                throw new IOException(
                        rec.type() + " at LSN " + rec.lsn() + " references unallocated pageId=" + pageId
                                + " (tracked bound=" + expectedNextAllocPageId + ")"
                );
            }
        }
    }

    private WalAnalyzer() {
    }

    /**
     * Scans and validates WAL records from {@code firstLSN} up to {@code log.getNextLSN()},
     * classifying transactions for redo and undo without mutating disk or buffer frames.
     */
    static Analysis analyze(LogManager log, int initialDiskPageCount) throws IOException {
        Objects.requireNonNull(log, "log must not be null");
        if (initialDiskPageCount < 0) {
            throw new IllegalArgumentException("initialDiskPageCount must be >= 0, got " + initialDiskPageCount);
        }
        if (log.isClosed() || log.isUnusable()) {
            throw new IllegalStateException("Cannot analyze closed or unusable LogManager");
        }

        long firstLSN = log.getFirstLSN();
        if (firstLSN != LogSequenceNumber.INITIAL_LSN) {
            throw new IOException(
                    "Compacted WAL history is not supported in Stage 4: firstLSN=" + firstLSN
                            + ", expected " + LogSequenceNumber.INITIAL_LSN
            );
        }

        long checkpointHeaderLSN = log.getCheckpointLSN();
        long endLSN = log.getNextLSN();
        if (firstLSN == endLSN) {
            if (checkpointHeaderLSN != 0L) {
                throw new IOException(
                        "Empty WAL has non-zero header checkpointLSN=" + checkpointHeaderLSN
                );
            }
            return new Analysis(
                    firstLSN,
                    endLSN,
                    firstLSN,
                    0L,
                    RecoveryResult.computeNextTxnId(0L),
                    0,
                    0,
                    0,
                    List.of(),
                    List.of(),
                    false,
                    -1,
                    0L
            );
        }

        Map<Long, TxEntry> txTable = new LinkedHashMap<>();
        AllocationTracker allocTracker = new AllocationTracker();
        long maxSeenTxnId = 0L;
        int totalRecordsScanned = 0;
        long validatedCheckpointRedoLSN = LogSequenceNumber.INVALID_LSN;

        long cursor = firstLSN;
        while (cursor < endLSN) {
            LogRecord rec = log.readRecord(cursor);
            if (rec.lsn() != cursor) {
                throw new IOException("WAL LSN mismatch at offset cursor " + cursor + ": got " + rec.lsn());
            }
            totalRecordsScanned++;
            if (rec.txnId() >= 1L && rec.txnId() > maxSeenTxnId) {
                maxSeenTxnId = rec.txnId();
            }

            switch (rec.type()) {
                case BEGIN -> handleBegin(txTable, rec);
                case PAGE_ALLOCATE -> handlePageAllocate(txTable, allocTracker, rec, initialDiskPageCount);
                case PAGE_WRITE -> handlePageWrite(txTable, allocTracker, rec, initialDiskPageCount);
                case CLR -> handleClr(log, txTable, allocTracker, rec, initialDiskPageCount);
                case ABORT -> handleAbort(txTable, rec);
                case COMMIT -> handleCommit(txTable, rec);
                case TX_END -> handleTxEnd(txTable, rec);
                case CHECKPOINT_END -> {
                    validateCheckpointRecord(txTable, rec);
                    if (rec.lsn() == checkpointHeaderLSN) {
                        validatedCheckpointRedoLSN = rec.redoLSN();
                    }
                }
            }

            cursor = Math.addExact(cursor, (long) rec.totalLength());
        }

        if (checkpointHeaderLSN != 0L && validatedCheckpointRedoLSN == LogSequenceNumber.INVALID_LSN) {
            throw new IOException(
                    "WAL header checkpointLSN=" + checkpointHeaderLSN + " was not encountered during analysis"
            );
        }
        long redoStartLSN = checkpointHeaderLSN != 0L ? validatedCheckpointRedoLSN : firstLSN;
        if (redoStartLSN < firstLSN || redoStartLSN > endLSN) {
            throw new IOException(
                    "Invalid redoStartLSN=" + redoStartLSN + " outside [" + firstLSN + ", " + endLSN + "]"
            );
        }

        long nextTxnId = RecoveryResult.computeNextTxnId(maxSeenTxnId);

        int endedCount = 0;
        int committedCount = 0;
        List<WinnerWithoutTxEnd> winnersWithoutTxEnd = new ArrayList<>();
        List<TxUndoTarget> losers = new ArrayList<>();

        for (TxEntry entry : txTable.values()) {
            switch (entry.status) {
                case ENDED -> {
                    endedCount++;
                    if (!entry.alreadyAborted) {
                        committedCount++;
                    }
                }
                case COMMITTED -> {
                    committedCount++;
                    winnersWithoutTxEnd.add(new WinnerWithoutTxEnd(entry.txnId, entry.lastLSN));
                }
                case ACTIVE, ABORTING -> {
                    long undoTarget = resolveUndoTarget(entry, entry.liveUndoCursor);
                    losers.add(new TxUndoTarget(
                            entry.txnId,
                            entry.beginLSN,
                            entry.lastLSN,
                            undoTarget,
                            entry.alreadyAborted
                    ));
                }
            }
        }

        losers.sort(Comparator.comparingLong(TxUndoTarget::undoTargetLSN).reversed());

        return new Analysis(
                firstLSN,
                endLSN,
                redoStartLSN,
                maxSeenTxnId,
                nextTxnId,
                totalRecordsScanned,
                endedCount,
                committedCount,
                List.copyOf(winnersWithoutTxEnd),
                List.copyOf(losers),
                allocTracker.firstAllocSeen,
                allocTracker.firstAllocSeen ? allocTracker.firstAllocPageId : -1,
                allocTracker.expectedNextAllocPageId
        );
    }

    private static void handleBegin(Map<Long, TxEntry> txTable, LogRecord rec) throws IOException {
        if (rec.prevLSN() != LogSequenceNumber.INVALID_LSN) {
            throw new IOException("BEGIN at LSN " + rec.lsn() + " has non-zero prevLSN=" + rec.prevLSN());
        }
        if (txTable.containsKey(rec.txnId())) {
            throw new IOException("Duplicate BEGIN for txnId=" + rec.txnId() + " at LSN " + rec.lsn());
        }
        txTable.put(rec.txnId(), new TxEntry(rec.txnId(), rec.lsn()));
    }

    private static void handlePageAllocate(
            Map<Long, TxEntry> txTable,
            AllocationTracker allocTracker,
            LogRecord rec,
            int initialDiskPageCount
    ) throws IOException {
        TxEntry entry = requireExpectedContinuation(txTable, rec, TxLifecycleStatus.ACTIVE);
        allocTracker.onPageAllocate(rec, initialDiskPageCount);
        entry.lastLSN = rec.lsn();
        entry.liveUndoCursor = rec.lsn();
        entry.chain.put(rec.lsn(), new ChainMeta(LogRecordType.PAGE_ALLOCATE, rec.prevLSN(), 0L));
    }

    private static void handlePageWrite(
            Map<Long, TxEntry> txTable,
            AllocationTracker allocTracker,
            LogRecord rec,
            int initialDiskPageCount
    ) throws IOException {
        TxEntry entry = requireExpectedContinuation(txTable, rec, TxLifecycleStatus.ACTIVE);
        allocTracker.validateReferencedPage(rec, rec.pageId(), initialDiskPageCount);
        entry.lastLSN = rec.lsn();
        entry.liveUndoCursor = rec.lsn();
        entry.chain.put(rec.lsn(), new ChainMeta(LogRecordType.PAGE_WRITE, rec.prevLSN(), 0L));
    }

    private static void handleClr(
            LogManager log,
            Map<Long, TxEntry> txTable,
            AllocationTracker allocTracker,
            LogRecord clr,
            int initialDiskPageCount
    ) throws IOException {
        TxEntry entry = txTable.get(clr.txnId());
        if (entry == null) {
            throw new IOException("CLR at LSN " + clr.lsn() + " references unknown txnId=" + clr.txnId());
        }
        if (entry.status != TxLifecycleStatus.ACTIVE && entry.status != TxLifecycleStatus.ABORTING) {
            throw new IOException(
                    "CLR at LSN " + clr.lsn() + " is illegal for txnId=" + clr.txnId()
                            + " in state " + entry.status
            );
        }
        if (clr.prevLSN() != entry.lastLSN) {
            throw new IOException(
                    "Invalid prevLSN at LSN " + clr.lsn() + " for txnId=" + clr.txnId()
                            + ": expected " + entry.lastLSN + ", got " + clr.prevLSN()
            );
        }

        long targetLsn = resolveUndoTarget(entry, entry.liveUndoCursor);
        ChainMeta targetMeta = entry.chain.get(targetLsn);
        if (targetMeta == null
                || (targetMeta.type() != LogRecordType.PAGE_WRITE
                        && targetMeta.type() != LogRecordType.PAGE_ALLOCATE)) {
            throw new IOException(
                    "CLR at LSN " + clr.lsn() + " for txnId=" + clr.txnId()
                            + " has no compensatable target at LSN " + targetLsn
                            + " (type=" + (targetMeta == null ? "null" : targetMeta.type()) + ")"
            );
        }

        // Strict contract: CLR.undoNextLSN must equal the exact compensated record's prevLSN.
        if (clr.undoNextLSN() != targetMeta.prevLSN()) {
            throw new IOException(
                    "CLR at LSN " + clr.lsn() + " has undoNextLSN=" + clr.undoNextLSN()
                            + ", expected compensated target's prevLSN=" + targetMeta.prevLSN()
                            + " (target LSN=" + targetLsn + ")"
            );
        }

        LogRecord targetFull = log.readRecord(targetLsn);
        if (targetFull.txnId() != clr.txnId() || targetFull.lsn() != targetLsn
                || targetFull.type() != targetMeta.type()) {
            throw new IOException(
                    "CLR target mismatch at LSN " + targetLsn + " while validating CLR at LSN " + clr.lsn()
            );
        }

        if (targetFull.type() == LogRecordType.PAGE_WRITE) {
            if (clr.pageId() == Constants.INVALID_PAGE_ID || clr.pageId() != targetFull.pageId()) {
                throw new IOException(
                        "CLR at LSN " + clr.lsn() + " pageId=" + clr.pageId()
                                + " does not match compensated PAGE_WRITE pageId=" + targetFull.pageId()
                );
            }
            allocTracker.validateReferencedPage(clr, clr.pageId(), initialDiskPageCount);
            if (clr.offset() != targetFull.offset()) {
                throw new IOException(
                        "CLR at LSN " + clr.lsn() + " offset=" + clr.offset()
                                + " does not match compensated PAGE_WRITE offset=" + targetFull.offset()
                );
            }
            byte[] clrAfter = clr.afterImage();
            byte[] origBefore = targetFull.beforeImage();
            if (!Arrays.equals(clrAfter, origBefore)) {
                throw new IOException(
                        "CLR at LSN " + clr.lsn() + " afterImage (len=" + clrAfter.length
                                + ") does not match compensated PAGE_WRITE beforeImage (len="
                                + origBefore.length + ") at target LSN " + targetLsn
                );
            }
        } else {
            if (clr.pageId() != Constants.INVALID_PAGE_ID
                    || clr.offset() != 0
                    || clr.afterImage().length != 0) {
                throw new IOException(
                        "CLR at LSN " + clr.lsn() + " compensating PAGE_ALLOCATE at LSN " + targetLsn
                                + " must have pageId=-1, offset=0, and empty page image"
                );
            }
        }

        entry.lastLSN = clr.lsn();
        entry.liveUndoCursor = clr.undoNextLSN();
        entry.chain.put(clr.lsn(), new ChainMeta(LogRecordType.CLR, clr.prevLSN(), clr.undoNextLSN()));
    }

    private static void handleAbort(Map<Long, TxEntry> txTable, LogRecord rec) throws IOException {
        TxEntry entry = requireExpectedContinuation(txTable, rec, TxLifecycleStatus.ACTIVE);
        entry.status = TxLifecycleStatus.ABORTING;
        entry.alreadyAborted = true;
        entry.lastLSN = rec.lsn();
        entry.chain.put(rec.lsn(), new ChainMeta(LogRecordType.ABORT, rec.prevLSN(), 0L));
    }

    private static void handleCommit(Map<Long, TxEntry> txTable, LogRecord rec) throws IOException {
        TxEntry entry = requireExpectedContinuation(txTable, rec, TxLifecycleStatus.ACTIVE);
        entry.status = TxLifecycleStatus.COMMITTED;
        entry.lastLSN = rec.lsn();
        entry.chain.clear();
    }

    private static void handleTxEnd(Map<Long, TxEntry> txTable, LogRecord rec) throws IOException {
        TxEntry entry = txTable.get(rec.txnId());
        if (entry == null) {
            throw new IOException("TX_END at LSN " + rec.lsn() + " references unknown txnId=" + rec.txnId());
        }
        if (rec.prevLSN() != entry.lastLSN) {
            throw new IOException(
                    "Invalid prevLSN at TX_END LSN " + rec.lsn() + " for txnId=" + rec.txnId()
                            + ": expected " + entry.lastLSN + ", got " + rec.prevLSN()
            );
        }
        if (entry.status == TxLifecycleStatus.COMMITTED) {
            entry.status = TxLifecycleStatus.ENDED;
            entry.lastLSN = rec.lsn();
            entry.chain.clear();
            return;
        }
        if (entry.status == TxLifecycleStatus.ABORTING) {
            long remainingTarget = resolveUndoTarget(entry, entry.liveUndoCursor);
            if (remainingTarget != entry.beginLSN) {
                throw new IOException(
                        "TX_END at LSN " + rec.lsn() + " for aborted txnId=" + rec.txnId()
                                + " encountered before undo reached BEGIN (remaining undoTarget="
                                + remainingTarget + ", beginLSN=" + entry.beginLSN + ")"
                );
            }
            entry.status = TxLifecycleStatus.ENDED;
            entry.lastLSN = rec.lsn();
            entry.chain.clear();
            return;
        }
        throw new IOException(
                "TX_END at LSN " + rec.lsn() + " is illegal for txnId=" + rec.txnId()
                        + " in state " + entry.status
        );
    }

    private static void validateCheckpointRecord(Map<Long, TxEntry> txTable, LogRecord ckpt) throws IOException {
        long expectedRedo;
        try {
            expectedRedo = Math.addExact(ckpt.lsn(), (long) ckpt.totalLength());
        } catch (ArithmeticException ex) {
            throw new IOException("CHECKPOINT_END redoLSN overflows signed long at LSN " + ckpt.lsn(), ex);
        }
        if (ckpt.redoLSN() != expectedRedo) {
            throw new IOException(
                    "CHECKPOINT_END at LSN " + ckpt.lsn() + " redoLSN=" + ckpt.redoLSN()
                            + " != expected " + expectedRedo
            );
        }

        Map<Long, Long> snapshotByTxn = new HashMap<>(ckpt.activeTransactions().size() * 2);
        for (LogRecord.ActiveTxnEntry activeEntry : ckpt.activeTransactions()) {
            if (snapshotByTxn.put(activeEntry.txnId(), activeEntry.lastLSN()) != null) {
                throw new IOException("Duplicate txnId " + activeEntry.txnId() + " in CHECKPOINT_END at " + ckpt.lsn());
            }
        }

        int expectedActiveCount = 0;
        for (TxEntry entry : txTable.values()) {
            if (entry.status == TxLifecycleStatus.ACTIVE || entry.status == TxLifecycleStatus.ABORTING) {
                expectedActiveCount++;
                Long recordedLastLsn = snapshotByTxn.get(entry.txnId);
                if (recordedLastLsn == null) {
                    throw new IOException(
                            "CHECKPOINT_END at LSN " + ckpt.lsn() + " omits active txnId=" + entry.txnId
                    );
                }
                if (recordedLastLsn != entry.lastLSN) {
                    throw new IOException(
                            "CHECKPOINT_END at LSN " + ckpt.lsn() + " lastLSN mismatch for txnId="
                                    + entry.txnId + ": expected " + entry.lastLSN + ", got " + recordedLastLsn
                    );
                }
            }
        }
        if (snapshotByTxn.size() != expectedActiveCount) {
            throw new IOException(
                    "CHECKPOINT_END at LSN " + ckpt.lsn() + " contains non-active transactions in snapshot"
                            + " (snapshot=" + snapshotByTxn.size() + ", active=" + expectedActiveCount + ")"
            );
        }
    }

    private static TxEntry requireExpectedContinuation(
            Map<Long, TxEntry> txTable,
            LogRecord rec,
            TxLifecycleStatus requiredStatus
    ) throws IOException {
        TxEntry entry = txTable.get(rec.txnId());
        if (entry == null) {
            throw new IOException(
                    rec.type() + " at LSN " + rec.lsn() + " references unknown txnId=" + rec.txnId()
            );
        }
        if (entry.status != requiredStatus) {
            throw new IOException(
                    rec.type() + " at LSN " + rec.lsn() + " is illegal for txnId=" + rec.txnId()
                            + " in state " + entry.status
            );
        }
        if (rec.prevLSN() != entry.lastLSN) {
            throw new IOException(
                    "Invalid prevLSN at " + rec.type() + " LSN " + rec.lsn() + " for txnId=" + rec.txnId()
                            + ": expected " + entry.lastLSN + ", got " + rec.prevLSN()
            );
        }
        return entry;
    }

    private static long resolveUndoTarget(TxEntry entry, long startLsn) throws IOException {
        long cursor = startLsn;
        int steps = 0;
        int maxSteps = entry.chain.size() + 1;
        while (steps < maxSteps) {
            ChainMeta meta = entry.chain.get(cursor);
            if (meta == null) {
                throw new IOException(
                        "Missing chain record at LSN " + cursor + " for txnId=" + entry.txnId
                );
            }
            if (meta.type() == LogRecordType.CLR) {
                cursor = meta.undoNextLSN();
                steps++;
            } else if (meta.type() == LogRecordType.ABORT) {
                cursor = meta.prevLSN();
                steps++;
            } else {
                return cursor;
            }
        }
        throw new IOException("Cycle detected in undo chain for txnId=" + entry.txnId);
    }
}
