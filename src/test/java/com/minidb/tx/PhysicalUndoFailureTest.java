package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PhysicalUndoFailureTest extends PhysicalUndoFixture {

    /** Rollback fails with no CLR, the page keeps {@code expected}, and the manager fail-stops. */
    private <T extends Throwable> void assertRefusedBeforeAnyClr(Class<T> type, Transaction tx, byte[] expected)
            throws Exception {
        assertThrows(type, () -> manager.rollback(tx));
        assertTrue(clrs().isEmpty());
        assertFailStopped(tx);
        assertArrayEquals(expected, image(pageId));
        assertPageReleased();
    }

    @Test
    void anAfterImageMismatchIsRefused() throws Exception {
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);
        Page page = pool.fetchPage(pageId);
        page.lockWrite();
        page.getData()[2] = 99; // an unlogged change
        page.unlockWrite();
        pool.unpinPage(pageId, false);
        byte[] changed = image(pageId);

        assertRefusedBeforeAnyClr(IllegalStateException.class, tx, changed);
    }

    @Test
    void anLsnRegressionIsRefused() throws Exception {
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);
        Page page = pool.fetchPage(pageId);
        page.lockWrite();
        page.setPageLSN(Long.MAX_VALUE - 1);
        page.unlockWrite();
        byte[] current = page.getData().clone();
        pool.unpinPage(pageId, false);

        assertThrows(IllegalStateException.class, () -> manager.rollback(tx));

        assertTrue(clrs().isEmpty());
        assertFailStopped(tx);
        assertArrayEquals(current, image(pageId));
    }

    @ParameterizedTest
    @CsvSource({"0,1", "4,2", "1,0"})
    void unsupportedImageLengthsAreRefused(int beforeLength, int afterLength) throws Exception {
        Transaction tx = beginWithLock();
        manager.logPageWrite(tx, pageId, 0, new byte[beforeLength], new byte[afterLength]);

        assertRefusedBeforeAnyClr(IllegalStateException.class, tx, new byte[Constants.PAGE_SIZE]);
    }

    @Test
    void aMissingPageIsRefused() throws Exception {
        Transaction tx = beginWithLock();
        manager.logPageWrite(tx, 999, 0, new byte[]{0}, new byte[]{1});

        assertRefusedBeforeAnyClr(IllegalArgumentException.class, tx, new byte[Constants.PAGE_SIZE]);
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void pageAllocateIsCompensatedWithClr(boolean toSavepoint) throws Exception {
        Transaction tx = beginWithLock();
        long savepoint = tx.getLastLSN();
        long allocate = manager.logPageAllocate(tx, 50, 50);
        write(tx, pageId, 0, 4, 1);

        if (toSavepoint) {
            manager.rollbackTo(tx, savepoint);
        } else {
            manager.rollback(tx);
        }

        List<LogRecord> clrs = clrs();
        assertEquals(2, clrs.size());
        assertEquals(allocate, clrs.get(0).undoNextLSN());
        assertEquals(pageId, clrs.get(0).pageId());
        assertEquals(savepoint, clrs.get(1).undoNextLSN());
        assertEquals(Constants.INVALID_PAGE_ID, clrs.get(1).pageId());
        assertEquals(!toSavepoint, records().stream().anyMatch(r -> r.type() == LogRecordType.ABORT));
        assertEquals(!toSavepoint, records().stream().anyMatch(r -> r.type() == LogRecordType.TX_END));
        assertArrayEquals(new byte[Constants.PAGE_SIZE], image(pageId));
        assertFalse(manager.isFailStop());
        if (toSavepoint) {
            assertEquals(TransactionState.ACTIVE, tx.getState());
            manager.commit(tx);
        } else {
            assertEquals(TransactionState.ABORTED, tx.getState());
        }
    }

    @Test
    void foreignOrMismatchedPageAllocateIsRefusedByHandler() throws Exception {
        Transaction tx = beginWithLock();
        long foreignLsn = log.appendPageAllocate(999L, log.appendBegin(999L), 0, 0);
        LogRecord foreignAlloc = log.readRecord(foreignLsn);
        PhysicalUndoHandler handler = new PhysicalUndoHandler(pool, log);
        ClrPublisher publisher = (targetTx, undone) -> {
            throw new AssertionError("CLR must not be published");
        };

        assertRefused(handler, tx, foreignAlloc, publisher, "does not belong");

        long ownLsn = manager.logPageAllocate(tx, 0, 0);
        LogRecord ownAlloc = log.readRecord(ownLsn);
        try (LogManager otherLog = LogManager.open(tempDir.resolve("other_alloc.wal"))) {
            assertRefused(new PhysicalUndoHandler(pool, otherLog), tx, ownAlloc, publisher, "share one LogManager");
        }
        manager.rollback(tx);
        assertEquals(TransactionState.ABORTED, tx.getState());
    }

    @Test
    void theHandlerChecksItsCallerPoolAndRecordBeforePublishing() throws Exception {
        Transaction tx = beginWithLock();
        LogRecord record = log.readRecord(write(tx, pageId, 0, 4, 1));
        LogRecord begin = log.readRecord(record.prevLSN());
        int[] published = {0};
        ClrPublisher publisher = (transaction, undone) -> {
            published[0]++;
            return 0L;
        };
        PhysicalUndoHandler handler = new PhysicalUndoHandler(pool, log);

        assertRefused(handler, tx, begin, publisher, "does not support");

        long foreignLsn = log.appendPageWrite(999L, log.appendBegin(999L), pageId, 0, new byte[]{0}, new byte[]{1});
        assertRefused(handler, tx, log.readRecord(foreignLsn), publisher, "does not belong");

        CompletableFuture<Void> otherThread = CompletableFuture.runAsync(() -> {
            try {
                handler.undoRecord(tx, record, publisher);
            } catch (IOException ex) {
                throw new AssertionError(ex);
            }
        });
        assertInstanceOf(TransactionException.class,
                assertThrows(ExecutionException.class, () -> otherThread.get(10, TimeUnit.SECONDS)).getCause());

        assertRefused(new PhysicalUndoHandler(new BufferPoolManager(2, disk), log),
                tx, record, publisher, "WAL-enforced");
        try (DiskManager empty = new DiskManager(tempDir.resolve("bootstrap.db"))) {
            // Shares the log, but is not yet strict.
            BufferPoolManager bootstrap = BufferPoolManager.forBootstrap(2, empty, log);
            assertRefused(new PhysicalUndoHandler(bootstrap, log), tx, record, publisher, "WAL-enforced");
        }
        try (LogManager otherLog = LogManager.open(tempDir.resolve("other.wal"))) {
            assertRefused(new PhysicalUndoHandler(pool, otherLog), tx, record, publisher, "share one LogManager");
        }

        manager.commit(tx);
        assertThrows(TransactionException.class, () -> handler.undoRecord(tx, record, publisher));
        assertEquals(0, published[0]);
        assertPageReleased();
    }

    private static void assertRefused(PhysicalUndoHandler handler, Transaction tx, LogRecord record,
                                      ClrPublisher publisher, String reason) {
        IllegalStateException refused =
                assertThrows(IllegalStateException.class, () -> handler.undoRecord(tx, record, publisher));
        assertTrue(refused.getMessage().contains(reason), refused.getMessage());
    }

    /** The write failed is the CLR: ABORT is the one write a full rollback makes before it. */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void aFailedClrAppendLeavesThePage(boolean uncertain) throws Exception {
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);
        IOException failure = new IOException("Simulated CLR write failure");
        ops.writesBeforeFailure = 1;
        ops.nextWriteFailure = failure;
        ops.failTruncate = uncertain;

        assertSame(failure, assertThrows(IOException.class, () -> manager.rollback(tx)));

        assertEquals(uncertain, log.isUnusable());
        assertFailStopped(tx);
        assertArrayEquals(imageWith(0, 4, 1), image(pageId));
        assertPageReleased();
        if (!uncertain) {
            assertTrue(clrs().isEmpty());
        }
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void anInstallFailureAfterTheClrFailStopsWithAWholeImage(boolean afterInstall) throws Exception {
        InternalError failure = new InternalError("Simulated install failure");
        wire(pool, new PhysicalUndoHandler(pool, log, (page, restored, lsn) -> {
            if (afterInstall) {
                page.installImage(restored, lsn);
            }
            throw failure;
        }));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);

        assertSame(failure, assertThrows(InternalError.class, () -> manager.rollback(tx)));

        assertEquals(1, clrs().size());
        assertFailStopped(tx);
        assertArrayEquals(afterInstall ? new byte[Constants.PAGE_SIZE] : imageWith(0, 4, 1), image(pageId));
        assertPageReleased();
    }

    @ParameterizedTest
    @CsvSource({"latch", "pin"})
    void aCleanupFailureFailStopsWithoutLeaking(String broken) throws Exception {
        wire(pool, new PhysicalUndoHandler(pool, log, (page, restored, lsn) -> {
            page.installImage(restored, lsn);
            if (broken.equals("latch")) {
                page.unlockWrite();
            } else {
                pool.unpinPage(pageId, false);
            }
        }));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);

        assertThrows(RuntimeException.class, () -> manager.rollback(tx));

        assertFailStopped(tx);
        assertPageReleased();
    }

    @Test
    void theOriginalFailureStaysPrimaryWhenCleanupAlsoFails() throws Exception {
        InternalError failure = new InternalError("Simulated install failure");
        wire(pool, new PhysicalUndoHandler(pool, log, (page, restored, lsn) -> {
            page.unlockWrite();
            throw failure;
        }));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);

        assertSame(failure, assertThrows(InternalError.class, () -> manager.rollback(tx)));

        assertEquals(1, failure.getSuppressed().length);
        assertInstanceOf(IllegalMonitorStateException.class, failure.getSuppressed()[0]);
        assertPageReleased();
    }

    @Test
    void aFullPoolDuringUndoFailStops() throws Exception {
        int other = newPageId();
        BufferPoolManager small = new BufferPoolManager(1, disk, log);
        wire(small, new PhysicalUndoHandler(small, log));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 4, 1);
        small.fetchPage(other); // the only frame stays pinned

        assertThrows(BufferPoolFullException.class, () -> manager.rollback(tx));

        assertTrue(clrs().isEmpty());
        assertFailStopped(tx);
    }
}
