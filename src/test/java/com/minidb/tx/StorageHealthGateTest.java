package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageHealthGateTest extends TxRuntimeFixture {

    private static final long TIMEOUT_SECONDS = 10;

    private void assertCommitRefused(Transaction tx) throws IOException {
        long next = log.getNextLSN();
        assertThrows(TransactionException.class, () -> manager.commit(tx));
        assertEquals(next, log.getNextLSN(), "nothing may be appended");
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
        assertTrue(manager.isTransactionRegistered(tx.getId()));
        assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        assertEquals(0, count(LogRecordType.COMMIT));
    }

    @Test
    void aWritingTransactionCannotCommit() throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        loseDisk();

        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertCommitRefused(tx);
        assertCommitRefused(tx);
    }

    @Test
    void aReadOnlyTransactionCannotCommitButCanRollBack() throws IOException {
        Transaction tx = beginWithLock();
        loseDisk();

        assertCommitRefused(tx);
        manager.rollback(tx);

        assertEquals(TransactionState.ABORTED, tx.getState());
        assertTrue(locks.getHeldMode(tx.getId(), TABLE).isEmpty());
        assertFalse(manager.isFailStop());
        assertEquals(1, count(LogRecordType.TX_END));
    }

    @Test
    void aCachedPageCannotBeMutated() throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        loseDisk();
        long next = log.getNextLSN();

        assertThrows(IllegalStateException.class, () -> write(tx, 0, 2));

        assertEquals(next, log.getNextLSN());
        assertEquals(1, byteAt(0));
        assertEquals(TransactionState.ACTIVE, tx.getState());
    }

    @Test
    void aManuallyWiredManagerAndMutatorAreGated() throws IOException {
        manager = new TransactionManager(log, locks);
        mutator = new TxPageMutator(manager, pool);
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        loseDisk();

        assertCommitRefused(tx);
    }

    @Test
    void anExplicitlyClosedDiskIsUnavailable() throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        disk.close();

        assertFalse(pool.isStorageAvailable());
        assertThrows(IllegalStateException.class, () -> write(tx, 0, 2));
        assertCommitRefused(tx);
    }

    @Test
    void aLossOnAnotherThreadBlocksTheCommit() throws Exception {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);

        CompletableFuture.runAsync(this::loseDisk).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertCommitRefused(tx);
    }

    @Test
    void aLossDuringTheCommitForceLeavesTheOutcomeUnknown() throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        long commitLsn = log.getNextLSN();
        ops.afterNextForce(this::loseDisk);

        assertThrows(TransactionException.class, () -> manager.commit(tx));

        assertStuck(tx, TransactionState.IN_DOUBT);
        assertTrue(log.getFlushedLSN() > commitLsn, "the COMMIT record is durable");
        assertEquals(LogRecordType.COMMIT, records().getLast().type());
        assertEquals(0, count(LogRecordType.TX_END));
    }

    /**
     * Runs {@code action} on the thread that began the transaction, and loses the disk while that
     * call is queued behind a checkpoint writer. Begin happens first: it needs the barrier too.
     */
    private void loseDiskWhileQueued(TransactionAction action, TransactionCheck check) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> begun = new CompletableFuture<>();
        CountDownLatch barrierHeld = new CountDownLatch(1);
        try {
            Future<?> worker = executor.submit(() -> {
                Transaction tx = beginWithLock();
                begun.complete(null);
                assertTrue(barrierHeld.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                check.verify(tx, assertThrows(RuntimeException.class, () -> action.run(tx)));
                return null;
            });
            begun.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            manager.withCheckpointWriteLock(() -> {
                barrierHeld.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
                while (!manager.hasQueuedCheckpointBarrierThreads()) {
                    assertTrue(System.nanoTime() < deadline, "call never queued on the barrier");
                    Thread.onSpinWait();
                }
                loseDisk();
                return null;
            });
            worker.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private interface TransactionAction {
        void run(Transaction tx) throws IOException;
    }

    private interface TransactionCheck {
        void verify(Transaction tx, RuntimeException refused) throws Exception;
    }

    private void assertStillActive(Transaction tx) {
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
        assertTrue(manager.isTransactionRegistered(tx.getId()));
        assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        assertSame(tx, manager.currentTransaction().orElseThrow());
    }

    @Test
    void aCommitQueuedOnTheBarrierRechecksStorage() throws Exception {
        loseDiskWhileQueued(tx -> manager.commit(tx), (tx, refused) -> {
            assertInstanceOf(TransactionException.class, refused);
            assertStillActive(tx);
            assertEquals(0, count(LogRecordType.COMMIT));
            assertEquals(tx.getLastLSN(), records().getLast().lsn(), "nothing was appended");
        });
    }

    @Test
    void aMutationQueuedOnTheBarrierRechecksStorage() throws Exception {
        loseDiskWhileQueued(tx -> write(tx, 0, 1), (tx, refused) -> {
            assertInstanceOf(IllegalStateException.class, refused);
            assertStillActive(tx);
            assertEquals(0, count(LogRecordType.PAGE_WRITE));
            assertEquals(tx.getBeginLSN(), records().getLast().lsn(), "nothing was appended");
            assertEquals(0, byteAt(0));
            assertPageReleased();
        });
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void rollbackNeedingUndoFailStopsWithoutUndoing(boolean toSavepoint) throws IOException {
        Transaction tx = beginWithLock();
        long savepoint = tx.getLastLSN();
        write(tx, 0, 1);
        loseDisk();

        assertThrows(TransactionException.class, () -> {
            if (toSavepoint) {
                manager.rollbackTo(tx, savepoint);
            } else {
                manager.rollback(tx);
            }
        });

        assertStuck(tx, TransactionState.ABORT_FAILED);
        assertEquals(toSavepoint ? 0 : 1, count(LogRecordType.ABORT));
        assertEquals(0, count(LogRecordType.CLR));
        assertEquals(0, count(LogRecordType.TX_END));
        assertEquals(1, byteAt(0));
    }

    /** Compensated pages may already be on disk as they were, so this is still not an abort. */
    @Test
    void rollbackAfterEverythingWasCompensatedStillFailStops() throws IOException {
        Transaction tx = beginWithLock();
        long savepoint = tx.getLastLSN();
        write(tx, 0, 1);
        manager.rollbackTo(tx, savepoint);
        loseDisk();

        assertThrows(TransactionException.class, () -> manager.rollback(tx));

        assertStuck(tx, TransactionState.ABORT_FAILED);
        assertEquals(1, count(LogRecordType.CLR));
        assertEquals(0, count(LogRecordType.TX_END));
    }

    @Test
    void rollbackToWithNothingAboveTheSavepointIsUnaffected() throws IOException {
        Transaction tx = beginWithLock();
        write(tx, 0, 1);
        loseDisk();

        manager.rollbackTo(tx, tx.getLastLSN());

        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
    }

    /** The disk is lost while the first CLR is written, with or without more records to undo. */
    @ParameterizedTest
    @CsvSource({"1,false", "2,false", "1,true", "2,true"})
    void aLossDuringUndoFailStops(int writes, boolean toSavepoint) throws IOException {
        Transaction tx = beginWithLock();
        long savepoint = tx.getLastLSN();
        for (int i = 0; i < writes; i++) {
            write(tx, i * 8, 1);
        }
        ops.beforeWrite(toSavepoint ? 0 : 1, this::loseDisk); // a full rollback writes ABORT first

        assertThrows(TransactionException.class, () -> {
            if (toSavepoint) {
                manager.rollbackTo(tx, savepoint);
            } else {
                manager.rollback(tx);
            }
        });

        assertStuck(tx, TransactionState.ABORT_FAILED);
        assertEquals(1, count(LogRecordType.CLR));
        assertEquals(0, count(LogRecordType.TX_END));
    }

    @Test
    void aDeadlockVictimCannotAbortOnceStorageIsLost() throws Exception {
        LockResource other = LockResource.table(2);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Transaction victim = beginWithLock();
            write(victim, 0, 1);
            CompletableFuture<Void> ready = new CompletableFuture<>();
            Future<?> survivor = executor.submit(() -> {
                Transaction tx = manager.begin(true);
                manager.acquireExclusiveLock(tx, other);
                ready.complete(null);
                manager.acquireExclusiveLock(tx, TABLE);
                return null;
            });
            ready.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!locks.hasQueuedWaiters(TABLE)) {
                assertTrue(System.nanoTime() < deadline, "survivor never queued");
                Thread.onSpinWait();
            }
            loseDisk();

            DeadlockException deadlock = assertThrows(DeadlockException.class,
                    () -> manager.acquireExclusiveLock(victim, other));

            assertInstanceOf(TransactionException.class, deadlock.getSuppressed()[0]);
            assertStuck(victim, TransactionState.ABORT_FAILED);
            assertEquals(1, count(LogRecordType.ABORT));
            assertEquals(0, count(LogRecordType.CLR));
            // The retained lock keeps the survivor waiting until it is interrupted.
            assertFalse(survivor.isDone());
            executor.shutdownNow();
            assertThrows(ExecutionException.class, () -> survivor.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }
}
