package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;

import java.io.IOException;
import java.util.Comparator;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * Coordinates startup crash recovery ({@code Preflight -> Analysis -> Redo -> Undo -> Durability})
 * before any normal database operations or {@link TxRuntime} transactions begin.
 *
 * <p><strong>Limitations:</strong> Compacted WAL history ({@code firstLSN != INITIAL_LSN}) is not
 * supported; {@link Page#getPageLSN()} is strictly in-memory so Redo replays all retained WAL
 * records from {@code redoStartLSN} deterministically; and undone {@code PAGE_ALLOCATE} records emit
 * compensation records without shrinking the {@code .db} file (leaving unlinked zero-filled pages).
 */
public final class RecoveryManager {

    private static final class RecoveryLoser {
        final long txnId;
        final long beginLSN;
        long lastLSN;
        long undoTargetLSN;
        boolean alreadyAborted;

        RecoveryLoser(WalAnalyzer.TxUndoTarget target) {
            this.txnId = target.txnId();
            this.beginLSN = target.beginLSN();
            this.lastLSN = target.lastLSN();
            this.undoTargetLSN = target.undoTargetLSN();
            this.alreadyAborted = target.alreadyAborted();
        }
    }

    private RecoveryManager() {
    }

    /**
     * Recovers the database backed by {@code diskManager}, {@code pool}, and {@code logManager},
     * forcing both WAL and data pages to disk before returning {@link RecoveryResult}.
     *
     * <p>Caller retains close ownership of all three resources on both success and failure.
     */
    public static RecoveryResult recover(
            DiskManager diskManager,
            BufferPoolManager pool,
            LogManager logManager
    ) throws IOException {
        Objects.requireNonNull(diskManager, "diskManager must not be null");
        Objects.requireNonNull(pool, "pool must not be null");
        Objects.requireNonNull(logManager, "logManager must not be null");

        int initialPageCount = validatePreflight(diskManager, pool, logManager);
        WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(logManager, initialPageCount);

        int redoneRecords = redoPass(diskManager, pool, logManager, analysis);
        UndoCounts undoCounts = undoPass(diskManager, pool, logManager, analysis);

        // Make all recovery-appended ABORT/CLR/TX_END records, recovered pages, and allocations durable.
        long recoveryEndLSN = logManager.getNextLSN();
        logManager.flushTo(recoveryEndLSN);
        pool.flushAllPages();
        diskManager.flush();

        return new RecoveryResult(
                analysis.firstLSN(),
                analysis.preRecoveryNextLSN(),
                analysis.redoStartLSN(),
                analysis.maxSeenTxnId(),
                analysis.nextTxnId(),
                analysis.totalRecordsScanned(),
                analysis.committedTransactionCount(),
                analysis.losers().size(),
                redoneRecords,
                undoCounts.undoneRecords,
                undoCounts.txEndAppended
        );
    }

    private static int validatePreflight(
            DiskManager diskManager,
            BufferPoolManager pool,
            LogManager logManager
    ) {
        if (diskManager.isClosed()) {
            throw new IllegalStateException("Recovery requires an open DiskManager");
        }
        int initialPageCount = diskManager.getPageCount();
        if (initialPageCount < 0) {
            throw new IllegalStateException("Invalid DiskManager pageCount: " + initialPageCount);
        }
        if (logManager.isClosed()) {
            throw new IllegalStateException("Recovery requires an open LogManager");
        }
        if (logManager.isUnusable()) {
            throw new IllegalStateException("Recovery cannot run on an unusable LogManager");
        }
        if (pool.isClosed()) {
            throw new IllegalStateException("Recovery requires an open BufferPoolManager");
        }
        if (pool.isBootstrapping()) {
            throw new IllegalStateException("Recovery cannot run while BufferPoolManager is in bootstrap mode");
        }
        if (!pool.isWalEnforced()) {
            throw new IllegalStateException("Recovery requires a strict WAL-enforced BufferPoolManager");
        }
        if (pool.getWalController() != logManager) {
            throw new IllegalStateException("BufferPoolManager and RecoveryManager must share one LogManager");
        }
        if (!pool.isStorageAvailable()) {
            throw new IllegalStateException("BufferPoolManager storage is unavailable");
        }
        if (pool.getFreeFrameCount() != pool.getPoolSize()) {
            throw new IllegalStateException(
                    "Recovery requires a fresh, empty BufferPoolManager (free="
                            + pool.getFreeFrameCount() + ", size=" + pool.getPoolSize() + ")"
            );
        }
        return initialPageCount;
    }

    private static int redoPass(
            DiskManager diskManager,
            BufferPoolManager pool,
            LogManager logManager,
            WalAnalyzer.Analysis analysis
    ) throws IOException {
        long cursor = analysis.redoStartLSN();
        long endLSN = analysis.preRecoveryNextLSN();
        int redone = 0;

        while (cursor < endLSN) {
            LogRecord rec = logManager.readRecord(cursor);
            if (rec.lsn() != cursor) {
                throw new IOException("Redo LSN mismatch at cursor " + cursor + ": got " + rec.lsn());
            }

            switch (rec.type()) {
                case PAGE_ALLOCATE -> {
                    if (redoPageAllocate(diskManager, rec)) {
                        redone++;
                    }
                }
                case PAGE_WRITE -> {
                    if (redoPageWriteOrClr(diskManager, pool, rec)) {
                        redone++;
                    }
                }
                case CLR -> {
                    if (rec.pageId() != Constants.INVALID_PAGE_ID && redoPageWriteOrClr(diskManager, pool, rec)) {
                        redone++;
                    }
                }
                case BEGIN, COMMIT, ABORT, TX_END, CHECKPOINT_END -> {
                    // Lifecycle/checkpoint markers require no physical page modification during Redo.
                }
            }

            cursor = Math.addExact(cursor, (long) rec.totalLength());
        }
        return redone;
    }

    private static boolean redoPageAllocate(DiskManager diskManager, LogRecord rec) throws IOException {
        int pageId = rec.pageId();
        int currentPageCount = diskManager.getPageCount();
        if (pageId < currentPageCount) {
            // Page already materialized on disk; preserve its existing bytes.
            return false;
        }
        if (pageId == currentPageCount) {
            int allocated = diskManager.allocatePage();
            if (allocated != pageId) {
                throw new IOException(
                        "PAGE_ALLOCATE redo mismatch at LSN " + rec.lsn()
                                + ": expected pageId=" + pageId + ", allocated=" + allocated
                );
            }
            return true;
        }
        throw new IOException(
                "Missing allocation gap during Redo at LSN " + rec.lsn()
                        + ": WAL pageId=" + pageId + " > DiskManager pageCount=" + currentPageCount
        );
    }

    private static boolean redoPageWriteOrClr(
            DiskManager diskManager,
            BufferPoolManager pool,
            LogRecord rec
    ) throws IOException {
        int pageId = rec.pageId();
        int pageCount = diskManager.getPageCount();
        if (pageId < 0 || pageId >= pageCount) {
            throw new IOException(
                    "Redo " + rec.type() + " at LSN " + rec.lsn() + " references missing pageId=" + pageId
                            + " (disk pageCount=" + pageCount + ")"
            );
        }
        byte[] afterImage = rec.afterImage();
        int offset = rec.offset();
        if (offset < 0 || afterImage.length < 1 || offset > Constants.PAGE_SIZE - afterImage.length) {
            throw new IOException("Invalid byte span in Redo " + rec.type() + " at LSN " + rec.lsn());
        }

        Page page = pool.fetchPage(pageId);
        Throwable failure = null;
        try {
            page.lockWrite();
            Throwable latchFailure = null;
            try {
                if (page.getPageLSN() >= rec.lsn()) {
                    return false;
                }
                byte[] updated = page.getData().clone();
                System.arraycopy(afterImage, 0, updated, offset, afterImage.length);
                page.installImage(updated, rec.lsn());
                return true;
            } catch (Throwable t) {
                latchFailure = t;
                throw t;
            } finally {
                try {
                    page.unlockWrite();
                } catch (Throwable cleanup) {
                    TxPageMutator.rethrowUnlessSuppressed(latchFailure, cleanup);
                }
            }
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            try {
                if (!pool.unpinPage(pageId, false)) {
                    throw new IllegalStateException("Page " + pageId + " lost its pin during redo");
                }
            } catch (Throwable cleanup) {
                TxPageMutator.rethrowUnlessSuppressed(failure, cleanup);
            }
        }
    }

    private record UndoCounts(int undoneRecords, int txEndAppended) {
    }

    private static UndoCounts undoPass(
            DiskManager diskManager,
            BufferPoolManager pool,
            LogManager logManager,
            WalAnalyzer.Analysis analysis
    ) throws IOException {
        int undoneRecords = 0;
        int txEndAppended = 0;

        if (!analysis.losers().isEmpty()) {
            PhysicalUndoHandler undoHandler = new PhysicalUndoHandler(pool, logManager);
            PriorityQueue<RecoveryLoser> queue = new PriorityQueue<>(
                    Comparator.comparingLong((RecoveryLoser l) -> l.undoTargetLSN).reversed()
            );
            for (WalAnalyzer.TxUndoTarget target : analysis.losers()) {
                queue.add(new RecoveryLoser(target));
            }

            while (!queue.isEmpty()) {
                RecoveryLoser loser = queue.poll();
                if (!loser.alreadyAborted) {
                    loser.lastLSN = logManager.appendAbort(loser.txnId, loser.lastLSN);
                    loser.alreadyAborted = true;
                }

                LogRecord rec = logManager.readRecord(loser.undoTargetLSN);
                if (rec.lsn() != loser.undoTargetLSN || rec.txnId() != loser.txnId) {
                    throw new IllegalStateException(
                            "Undo target mismatch: expected txnId=" + loser.txnId
                                    + " at LSN " + loser.undoTargetLSN
                                    + ", got txnId=" + rec.txnId() + " at LSN " + rec.lsn()
                    );
                }

                switch (rec.type()) {
                    case BEGIN -> {
                        if (rec.lsn() != loser.beginLSN || rec.prevLSN() != LogSequenceNumber.INVALID_LSN) {
                            throw new IllegalStateException(
                                    "Corrupted BEGIN termination at LSN " + rec.lsn() + " for txnId=" + loser.txnId
                            );
                        }
                        logManager.appendTxEnd(loser.txnId, loser.lastLSN);
                        txEndAppended++;
                    }
                    case CLR -> {
                        if (rec.undoNextLSN() < analysis.firstLSN() || rec.undoNextLSN() >= rec.lsn()) {
                            throw new IllegalStateException(
                                    "Invalid CLR undoNextLSN=" + rec.undoNextLSN() + " at LSN " + rec.lsn()
                            );
                        }
                        loser.undoTargetLSN = rec.undoNextLSN();
                        queue.add(loser);
                    }
                    case PAGE_WRITE -> {
                        if (rec.pageId() >= diskManager.getPageCount()) {
                            throw new IOException(
                                    "Undo PAGE_WRITE at LSN " + rec.lsn()
                                            + " references missing pageId=" + rec.pageId()
                                            + " (disk pageCount=" + diskManager.getPageCount() + ")"
                            );
                        }
                        final long txnId = loser.txnId;
                        final long prevLsn = loser.lastLSN;
                        long clrLsn = undoHandler.undoPageWrite(rec, () ->
                                logManager.appendClrPageWrite(
                                        txnId,
                                        prevLsn,
                                        rec.prevLSN(),
                                        rec.pageId(),
                                        rec.offset(),
                                        rec.beforeImage()
                                )
                        );
                        loser.lastLSN = clrLsn;
                        loser.undoTargetLSN = rec.prevLSN();
                        undoneRecords++;
                        queue.add(loser);
                    }
                    case PAGE_ALLOCATE -> {
                        long clrLsn = logManager.appendClrPageAllocate(loser.txnId, loser.lastLSN, rec.prevLSN());
                        loser.lastLSN = clrLsn;
                        loser.undoTargetLSN = rec.prevLSN();
                        undoneRecords++;
                        queue.add(loser);
                    }
                    default -> throw new IllegalStateException(
                            "Unexpected WAL record type " + rec.type()
                                    + " during Undo at LSN " + rec.lsn() + " for txnId=" + loser.txnId
                    );
                }
            }
        }

        for (WalAnalyzer.WinnerWithoutTxEnd winner : analysis.winnersWithoutTxEnd()) {
            logManager.appendTxEnd(winner.txnId(), winner.commitLSN());
            txEndAppended++;
        }

        return new UndoCounts(undoneRecords, txEndAppended);
    }
}
