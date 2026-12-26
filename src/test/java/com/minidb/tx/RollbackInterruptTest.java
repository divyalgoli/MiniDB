package com.minidb.tx;

import com.minidb.storage.BufferPoolManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RollbackInterruptTest extends TxRuntimeFixture {

    private static final long TIMEOUT_SECONDS = 10;

    @AfterEach
    void clearInterrupt() {
        Thread.interrupted();
    }

    private static void interruptSelf() {
        Thread.currentThread().interrupt();
    }

    /** A one-frame pool with the written page evicted, so that undo has to read the disk. */
    private Transaction writeThenEvict() throws IOException {
        int other = pool.newPage().getPageId();
        pool.unpinPage(other, false);
        useRuntime(new BufferPoolManager(1, disk, log));
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        pool.fetchPage(other);
        pool.unpinPage(other, false);
        return tx;
    }

    @Test
    void aThreadInterruptedWhileWaitingForALockCanRollBack() throws Exception {
        LockResource held = LockResource.table(2);
        Transaction holder = manager.begin(true);
        manager.acquireExclusiveLock(holder, held);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Transaction> waiter = executor.submit(() -> {
                Transaction tx = beginWithLock();
                write(tx, 0, 1);
                assertThrows(TransactionException.class, () -> manager.acquireExclusiveLock(tx, held));
                assertTrue(Thread.currentThread().isInterrupted());
                manager.rollback(tx);
                assertTrue(Thread.interrupted(), "interrupt status restored");
                return tx;
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!locks.hasQueuedWaiters(held)) {
                assertTrue(System.nanoTime() < deadline, "waiter never queued");
                Thread.onSpinWait();
            }
            executor.shutdownNow();

            Transaction tx = waiter.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertEquals(TransactionState.ABORTED, tx.getState());
            assertTrue(locks.getHeldMode(tx.getId(), TABLE).isEmpty());
            assertFalse(log.isUnusable());
            assertFalse(disk.isClosed());
            assertEquals(0, byteAt(0));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void aPendingInterruptSurvivesRollbackThatReadsTheDisk() throws IOException {
        Transaction tx = writeThenEvict();
        interruptSelf();

        manager.rollback(tx);

        assertTrue(Thread.interrupted());
        assertEquals(TransactionState.ABORTED, tx.getState());
        assertFalse(log.isUnusable());
        assertFalse(disk.isClosed());
        assertEquals(0, byteAt(0));
    }

    @Test
    void aPendingInterruptSurvivesRollbackTo() throws IOException {
        Transaction tx = writeThenEvict();
        long savepoint = tx.getLastLSN();
        write(tx, 8, 2);
        interruptSelf();

        manager.rollbackTo(tx, savepoint);

        assertTrue(Thread.interrupted());
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(log.isUnusable());
        assertFalse(disk.isClosed());
        assertEquals(0, byteAt(8));
        manager.commit(tx);
    }

    @Test
    void aPendingInterruptSurvivesARefusedSavepoint() throws IOException {
        Transaction tx = beginWithLock();
        interruptSelf();

        assertThrows(TransactionException.class, () -> manager.rollbackTo(tx, -5L));

        assertTrue(Thread.interrupted());
        assertEquals(TransactionState.ACTIVE, tx.getState());
    }

    /** Skipping four reads passes preflight (two records) and reaches the undo loop. */
    @ParameterizedTest
    @CsvSource({"read,0,0", "read,4,1", "write,0,0", "write,1,1"})
    void aNewInterruptDuringWalIoFailStops(String io, int skipped, int abortRecords) throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        if (io.equals("read")) {
            ops.beforeRead(skipped, RollbackInterruptTest::interruptSelf);
        } else {
            ops.beforeWrite(skipped, RollbackInterruptTest::interruptSelf);
        }

        assertThrows(ClosedByInterruptException.class, () -> manager.rollback(tx));

        assertTrue(Thread.interrupted(), "a new interrupt is not swallowed");
        assertTrue(log.isUnusable());
        assertFalse(disk.isClosed());
        assertStuck(tx, TransactionState.ABORT_FAILED);
        assertEquals(1, byteAt(0));
        log.close();
        try (LogManager reopened = LogManager.open(tempDir.resolve("mutator.wal"))) {
            var records = reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN);
            assertEquals(abortRecords, records.stream().filter(r -> r.type() == LogRecordType.ABORT).count());
            assertFalse(records.stream().anyMatch(
                    r -> r.type() == LogRecordType.CLR || r.type() == LogRecordType.TX_END));
        }
    }

    /** The interrupt lands after the last WAL read before the page is fetched. */
    @Test
    void aNewInterruptDuringDatabaseIoFailStops() throws IOException {
        Transaction tx = writeThenEvict();
        ops.afterRead(7, RollbackInterruptTest::interruptSelf);

        assertThrows(ClosedByInterruptException.class, () -> manager.rollback(tx));

        assertTrue(Thread.interrupted());
        assertTrue(disk.isClosed());
        assertFalse(log.isUnusable());
        assertStuck(tx, TransactionState.ABORT_FAILED);
        assertEquals(1, count(LogRecordType.ABORT));
        assertEquals(0, count(LogRecordType.CLR));
        assertEquals(0, count(LogRecordType.TX_END));
    }
}
