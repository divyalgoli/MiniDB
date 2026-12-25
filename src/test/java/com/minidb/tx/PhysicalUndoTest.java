package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PhysicalUndoTest extends PhysicalUndoFixture {

    private static final long TIMEOUT_SECONDS = 10;
    private static final byte[] ZEROS = new byte[Constants.PAGE_SIZE];

    @Test
    void rollbackRestoresTheBytesAndLogsTheCompensation() throws Exception {
        Transaction tx = beginWithLock();
        long write = write(tx, pageId, 100, 20, 7);

        manager.rollback(tx);

        assertEquals(TransactionState.ABORTED, tx.getState());
        assertTrue(locks.getHeldMode(tx.getId(), TABLE).isEmpty());
        assertFalse(manager.isTransactionRegistered(tx.getId()));
        assertArrayEquals(ZEROS, image(pageId));

        LogRecord undone = log.readRecord(write);
        List<LogRecord> all = records();
        assertEquals(List.of(LogRecordType.BEGIN, LogRecordType.PAGE_WRITE, LogRecordType.ABORT,
                LogRecordType.CLR, LogRecordType.TX_END), all.stream().map(LogRecord::type).toList());
        LogRecord clr = all.get(3);
        assertEquals(tx.getId().value(), clr.txnId());
        assertEquals(all.get(2).lsn(), clr.prevLSN());
        assertEquals(undone.prevLSN(), clr.undoNextLSN());
        assertEquals(pageId, clr.pageId());
        assertEquals(100, clr.offset());
        assertArrayEquals(undone.beforeImage(), clr.afterImage());

        Page page = pool.fetchPage(pageId);
        assertEquals(clr.lsn(), page.getPageLSN());
        assertTrue(page.isDirty());
        pool.unpinPage(pageId, false);
        assertPageReleased();
    }

    @Test
    void overlappingWritesToOnePageAreUndoneNewestFirst() throws Exception {
        Transaction tx = beginWithLock();
        long first = write(tx, pageId, 0, 100, 1);
        long second = write(tx, pageId, 50, 100, 2);
        long third = write(tx, pageId, 75, 10, 3);

        manager.rollback(tx);

        assertArrayEquals(ZEROS, image(pageId));
        List<LogRecord> clrs = clrs();
        assertEquals(List.of(75, 50, 0), clrs.stream().map(LogRecord::offset).toList());
        assertEquals(List.of(second, first, log.readRecord(first).prevLSN()),
                clrs.stream().map(LogRecord::undoNextLSN).toList());
        assertEquals(clrs.get(0).lsn(), clrs.get(1).prevLSN());
        assertEquals(clrs.get(1).lsn(), clrs.get(2).prevLSN());
        assertArrayEquals(log.readRecord(third).beforeImage(), clrs.get(0).afterImage());
        assertPageReleased();
    }

    @Test
    void severalPagesAreRestoredThroughAOneFramePoolUnderTheWalRule() throws Exception {
        int second = newPageId();
        int third = newPageId();
        BufferPoolManager small = new BufferPoolManager(1, disk, log);
        wire(small, new PhysicalUndoHandler(small, log));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 8, 1);
        write(tx, second, 10, 8, 2);
        write(tx, third, 20, 8, 3);

        manager.rollback(tx);

        small.flushAllPages();
        assertTrue(log.getFlushedLSN() > clrs().getLast().lsn());
        for (int page : new int[]{pageId, second, third}) {
            byte[] onDisk = new byte[Constants.PAGE_SIZE];
            disk.readPage(page, onDisk);
            assertArrayEquals(ZEROS, onDisk);
        }
    }

    @Test
    void rollbackToAndThenRollbackNeverUndoARecordTwice() throws Exception {
        Transaction tx = beginWithLock();
        long w1 = write(tx, pageId, 0, 10, 1);
        long s1 = tx.getLastLSN();
        long w2 = write(tx, pageId, 5, 10, 2);
        long s2 = tx.getLastLSN();
        long w3 = write(tx, pageId, 8, 10, 3);

        manager.rollbackTo(tx, s2);
        byte[] atS2 = image(pageId);
        assertEquals(2, atS2[5]);
        assertEquals(1, atS2[0]);
        assertEquals(0, atS2[17]);

        long afterFirst = log.getNextLSN();
        manager.rollbackTo(tx, s2);
        assertEquals(afterFirst, log.getNextLSN(), "nothing left to undo above the savepoint");
        assertArrayEquals(atS2, image(pageId));

        manager.rollbackTo(tx, s1);
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertArrayEquals(imageWith(0, 10, 1), image(pageId));
        assertThrows(TransactionException.class, () -> manager.rollbackTo(tx, s2), "no longer an ancestor");

        long w4 = write(tx, pageId, 100, 4, 4);
        manager.rollback(tx);

        assertArrayEquals(ZEROS, image(pageId));
        // One CLR per write, and each CLR skips exactly the record it compensated.
        assertEquals(List.of(log.readRecord(w3).prevLSN(), log.readRecord(w2).prevLSN(),
                        log.readRecord(w4).prevLSN(), log.readRecord(w1).prevLSN()),
                clrs().stream().map(LogRecord::undoNextLSN).toList());
        assertPageReleased();
    }

    @Test
    void theClrIsInTheLogBeforeThePageChanges() throws Exception {
        boolean[] checked = {false};
        wire(pool, new PhysicalUndoHandler(pool, log, (page, restored, lsn) -> {
            try {
                assertEquals(LogRecordType.CLR, log.readRecord(lsn).type());
            } catch (IOException ex) {
                throw new AssertionError(ex);
            }
            assertEquals(9, page.getData()[0]);
            assertEquals(0, restored[0]);
            page.installImage(restored, lsn);
            checked[0] = true;
        }));
        Transaction tx = beginWithLock();
        write(tx, pageId, 0, 1, 9);

        manager.rollback(tx);

        assertTrue(checked[0]);
    }

    @Test
    void aDeadlockVictimsWritesAreUndoneAndTheSurvivorCommits() throws Exception {
        LockResource other = LockResource.table(2);
        int survivorPage = newPageId();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Transaction victim = beginWithLock();
            write(victim, pageId, 0, 4, 5);

            CompletableFuture<Void> ready = new CompletableFuture<>();
            Future<Transaction> survivor = executor.submit(() -> {
                Transaction tx = manager.begin(true);
                manager.acquireExclusiveLock(tx, other);
                mutator.mutate(tx, other, survivorPage, fill(0, 4, 6));
                ready.complete(null);
                manager.acquireExclusiveLock(tx, TABLE); // blocks until the victim is rolled back
                mutator.mutate(tx, TABLE, pageId, fill(8, 4, 6));
                manager.commit(tx);
                return tx;
            });
            ready.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!locks.hasQueuedWaiters(TABLE)) {
                assertTrue(System.nanoTime() < deadline, "survivor never queued");
                Thread.onSpinWait();
            }

            assertThrows(DeadlockException.class, () -> manager.acquireExclusiveLock(victim, other));

            assertEquals(TransactionState.ABORTED, victim.getState());
            assertEquals(TransactionState.COMMITTED,
                    survivor.get(TIMEOUT_SECONDS, TimeUnit.SECONDS).getState());
            assertFalse(manager.isFailStop());
            assertArrayEquals(imageWith(8, 4, 6), image(pageId));
            assertArrayEquals(imageWith(0, 4, 6), image(survivorPage));
        } finally {
            executor.shutdownNow();
        }
    }
}
