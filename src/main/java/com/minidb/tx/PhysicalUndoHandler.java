package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Undoes one {@code PAGE_WRITE} record by publishing a compensation log record and then installing
 * the record's before-image.
 *
 * <p>Called by {@link TransactionManager}, which holds the checkpoint read barrier and the
 * transaction's locks. This handler takes the buffer pool lock (only inside pool calls), then the
 * page latch, then, through the publisher, the log lock. The thread rolling back must hold no page
 * latch or pin: a read latch on a page being undone would self-deadlock.
 *
 * <p>Every check and allocation happens before the CLR is published. The handler does not decide
 * what a failure means: it throws, and the manager fail-stops the rollback, keeping the
 * transaction registered with its locks. {@code PAGE_ALLOCATE} cannot be undone and is rejected.
 *
 * <p>The current bytes must equal the record's after-image. This relies on undo running newest
 * first and on every change to the page having been logged.
 */
public final class PhysicalUndoHandler implements UndoRecordHandler {

    /** Callback used by crash recovery to append a CLR without a thread-bound {@link Transaction}. */
    @FunctionalInterface
    interface RecoveryClrPublisher {
        long publishClr() throws IOException;
    }

    private final BufferPoolManager pool;
    private final LogManager log;
    private final TxPageMutator.ImageInstaller installer;

    PhysicalUndoHandler(BufferPoolManager pool, LogManager log) {
        this(pool, log, Page::installImage);
    }

    PhysicalUndoHandler(BufferPoolManager pool, LogManager log, TxPageMutator.ImageInstaller installer) {
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.log = Objects.requireNonNull(log, "log must not be null");
        this.installer = Objects.requireNonNull(installer, "installer must not be null");
    }

    @Override
    public long undoRecord(Transaction tx, LogRecord undone, ClrPublisher publisher) throws IOException {
        Objects.requireNonNull(tx, "tx must not be null");
        Objects.requireNonNull(undone, "undone must not be null");
        Objects.requireNonNull(publisher, "publisher must not be null");
        validateTransactionContext(tx);
        if (undone.type() == LogRecordType.PAGE_ALLOCATE) {
            validatePoolAndLog(undone, tx.getId().value());
            if (undone.pageId() < 0 || undone.prevPageCount() != undone.pageId()) {
                throw new IllegalStateException(
                        "PAGE_ALLOCATE at LSN " + undone.lsn() + " has invalid pageId/prevPageCount: "
                                + undone.pageId() + "/" + undone.prevPageCount()
                );
            }
            return publisher.publishClr(tx, undone);
        }
        validatePageWriteAndPool(undone, tx.getId().value());
        return undoValidatedPageWrite(undone, () -> publisher.publishClr(tx, undone));
    }

    /**
     * Undoes a validated {@code PAGE_WRITE} record without requiring a thread-bound
     * {@link Transaction}, publishing the CLR through {@code publisher} before installing the
     * restored before-image. Does not support {@code PAGE_ALLOCATE}.
     */
    long undoPageWrite(LogRecord undone, RecoveryClrPublisher publisher) throws IOException {
        Objects.requireNonNull(undone, "undone must not be null");
        Objects.requireNonNull(publisher, "publisher must not be null");
        if (undone.txnId() < 1L) {
            throw new IllegalStateException("Record at LSN " + undone.lsn() + " has invalid txnId=" + undone.txnId());
        }
        validatePageWriteAndPool(undone, null);
        return undoValidatedPageWrite(undone, publisher);
    }

    private long undoValidatedPageWrite(LogRecord undone, RecoveryClrPublisher publisher) throws IOException {
        int pageId = undone.pageId();
        Page page = pool.fetchPage(pageId);
        Throwable failure = null;
        try {
            return undoLatched(undone, publisher, page);
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            try {
                if (!pool.unpinPage(pageId, false)) {
                    throw new IllegalStateException("Page " + pageId + " lost its pin during undo");
                }
            } catch (Throwable cleanup) {
                TxPageMutator.rethrowUnlessSuppressed(failure, cleanup);
            }
        }
    }

    private static void validateTransactionContext(Transaction tx) {
        if (tx.getOwnerThreadId() != Thread.currentThread().threadId()) {
            throw new TransactionException("Transaction " + tx.getId() + " belongs to another thread");
        }
        TransactionState state = tx.getState();
        if (state != TransactionState.ROLLING_BACK && state != TransactionState.ACTIVE) {
            throw new TransactionException("Cannot undo for " + tx.getId() + " in state " + state);
        }
    }

    private void validatePoolAndLog(LogRecord undone, Long expectedTxnId) {
        if (expectedTxnId != null && undone.txnId() != expectedTxnId) {
            throw new IllegalStateException(
                    "Record at LSN " + undone.lsn() + " does not belong to txnId " + expectedTxnId);
        }
        if (!pool.isWalEnforced()) {
            throw new IllegalStateException("Physical undo requires a WAL-enforced buffer pool");
        }
        if (pool.getWalController() != log) {
            throw new IllegalStateException("Buffer pool and undo handler must share one LogManager");
        }
        if (log.isUnusable()) {
            throw new IllegalStateException("LogManager is unusable");
        }
    }

    private void validatePageWriteAndPool(LogRecord undone, Long expectedTxnId) {
        if (undone.type() != LogRecordType.PAGE_WRITE) {
            throw new IllegalStateException(
                    "Physical undo does not support " + undone.type() + " at LSN " + undone.lsn());
        }
        validatePoolAndLog(undone, expectedTxnId);
        int offset = undone.offset();
        int length = undone.beforeImage().length;
        if (undone.pageId() < 0 || offset < 0 || length < 1 || length != undone.afterImage().length
                || offset > Constants.PAGE_SIZE - length) {
            throw new IllegalStateException(
                    "Record at LSN " + undone.lsn() + " has an unsupported page, span or image length");
        }
    }

    private long undoLatched(LogRecord undone, RecoveryClrPublisher publisher, Page page)
            throws IOException {
        page.lockWrite();
        Throwable failure = null;
        try {
            long pageLSN = page.getPageLSN();
            long nextLSN = log.getNextLSN();
            if (nextLSN <= pageLSN) {
                throw new IllegalStateException("Page " + undone.pageId() + " has pageLSN " + pageLSN
                        + ", not below the next LSN " + nextLSN);
            }
            byte[] before = undone.beforeImage();
            byte[] after = undone.afterImage();
            byte[] current = page.getData();
            int offset = undone.offset();
            if (!Arrays.equals(current, offset, offset + after.length, after, 0, after.length)) {
                throw new IllegalStateException("Page " + undone.pageId()
                        + " does not match the after-image of the record at LSN " + undone.lsn());
            }
            byte[] restored = current.clone();
            System.arraycopy(before, 0, restored, offset, before.length);

            long clrLsn = publisher.publishClr();
            // installImage rejects an LSN that does not advance pageLSN, before changing anything.
            installer.install(page, restored, clrLsn);
            return clrLsn;
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            try {
                page.unlockWrite();
            } catch (Throwable cleanup) {
                TxPageMutator.rethrowUnlessSuppressed(failure, cleanup);
            }
        }
    }
}
