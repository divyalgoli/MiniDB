package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionManagerCommitCallbackTest {

    private static final LockResource RES = LockResource.table(1);

    @TempDir
    Path tempDir;

    @Test
    void commitReconcilerRunsOnceBeforeUnlockAndReceivesRollbackTargetLsn() throws Exception {
        Path db = tempDir.resolve("cb_once.db");
        Path wal = tempDir.resolve("cb_once.wal");
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = BufferPoolManager.forBootstrap(2, dm, lm);
            pool.newPage();
            pool.unpinPage(0, false);
            pool.completeBootstrap();

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            TransactionManager mgr = runtime.manager();

            AtomicInteger commitCount = new AtomicInteger();
            AtomicLong seenSavepointTarget = new AtomicLong();
            AtomicLong seenFullTarget = new AtomicLong();

            mgr.addCommitReconciler(tx -> {
                assertEquals(TransactionState.COMMITTED, tx.getState());
                assertEquals(0, mgr.getCheckpointBarrierReadHoldCount());
                assertEquals(LockMode.EXCLUSIVE, mgr.getLockManager().getHeldMode(tx.getId(), RES).orElse(null));
                commitCount.incrementAndGet();
            });
            mgr.addRollbackReconciler(new RollbackReconciler() {
                @Override
                public void reconcileAfterRollback(Transaction tx, boolean fullRollback) {
                    throw new AssertionError("3-arg method should be invoked");
                }

                @Override
                public void reconcileAfterRollback(Transaction tx, boolean fullRollback, long targetLSN) {
                    if (fullRollback) {
                        seenFullTarget.set(targetLSN);
                    } else {
                        seenSavepointTarget.set(targetLSN);
                    }
                }
            });

            Transaction tx1 = mgr.begin(true);
            mgr.acquireExclusiveLock(tx1, RES);
            runtime.mutator().mutate(tx1, RES, 0, scratch -> {
                scratch.getData()[0] = 1;
                return null;
            });
            mgr.commit(tx1);
            assertEquals(1, commitCount.get());
            assertTrue(mgr.getLockManager().getHeldMode(tx1.getId(), RES).isEmpty());

            Transaction tx2 = mgr.begin(true);
            mgr.acquireExclusiveLock(tx2, RES);
            long sp = tx2.getLastLSN();
            runtime.mutator().mutate(tx2, RES, 0, scratch -> {
                scratch.getData()[1] = 2;
                return null;
            });
            mgr.rollbackTo(tx2, sp);
            assertEquals(sp, seenSavepointTarget.get());

            mgr.rollback(tx2);
            assertEquals(tx2.getBeginLSN(), seenFullTarget.get());
            assertEquals(1, commitCount.get());
            pool.close();
        }
    }

    @Test
    void commitCallbackFailureFailStopsRetainsLocksAndPreservesDurableCommit() throws Exception {
        Path db = tempDir.resolve("cb_fail.db");
        Path wal = tempDir.resolve("cb_fail.wal");
        TransactionId txId;
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = BufferPoolManager.forBootstrap(2, dm, lm);
            pool.newPage();
            pool.unpinPage(0, false);
            pool.completeBootstrap();

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            TransactionManager mgr = runtime.manager();

            AtomicInteger invocations = new AtomicInteger();
            mgr.addCommitReconciler(tx -> {
                invocations.incrementAndGet();
                throw new IOException("Simulated commit callback failure");
            });

            Transaction tx = mgr.begin(true);
            txId = tx.getId();
            mgr.acquireExclusiveLock(tx, RES);
            runtime.mutator().mutate(tx, RES, 0, scratch -> {
                scratch.getData()[10] = 77;
                return null;
            });

            assertThrows(IOException.class, () -> mgr.commit(tx));
            assertEquals(1, invocations.get());
            assertEquals(TransactionState.COMMITTED, tx.getState());
            assertTrue(mgr.isFailStop());
            assertEquals(LockMode.EXCLUSIVE, mgr.getLockManager().getHeldMode(txId, RES).orElse(null));
            assertThrows(IllegalStateException.class, () -> mgr.begin(false));
            pool.closeDiscardingDirtyOnFailStop();
        }

        // Durable WAL COMMIT must still recover the committed write.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, recovered.committedTransactions());
            Page p = pool.fetchPage(0);
            assertEquals(77, p.getData()[10]);
            pool.unpinPage(0, false);
            pool.close();
        }
    }

    @Test
    void commitCallbacksNeverRunOnCleanAppendFailureOrInDoubtFlushFailure() throws Exception {
        Path db = tempDir.resolve("cb_no_run.db");
        Path wal = tempDir.resolve("cb_no_run.wal");
        TxPageMutatorFixture.Ops ops = new TxPageMutatorFixture.Ops();
        List<String> events = new ArrayList<>();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal, ops)) {
            BufferPoolManager pool = BufferPoolManager.forBootstrap(2, dm, lm);
            pool.newPage();
            pool.unpinPage(0, false);
            pool.completeBootstrap();

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            TransactionManager mgr = runtime.manager();
            mgr.addCommitReconciler(tx -> events.add("commit:" + tx.getId().value()));
            mgr.addRollbackReconciler((tx, full) -> events.add("rollback:" + full + ":" + tx.getId().value()));

            // Case A: clean appendCommit failure -> rollback reconciler runs, commit reconciler does not.
            Transaction txA = mgr.begin(true);
            mgr.acquireExclusiveLock(txA, RES);
            runtime.mutator().mutate(txA, RES, 0, scratch -> {
                scratch.getData()[0] = 5;
                return null;
            });
            ops.nextWriteFailure = new IOException("Clean commit append failure");
            assertThrows(IOException.class, () -> mgr.commit(txA));
            assertEquals(List.of("rollback:true:" + txA.getId().value()), events);

            // Case B: IN_DOUBT via flushTo failure -> neither commit nor rollback reconciler runs.
            events.clear();
            Transaction txB = mgr.begin(true);
            mgr.acquireExclusiveLock(txB, RES);
            runtime.mutator().mutate(txB, RES, 0, scratch -> {
                scratch.getData()[0] = 6;
                return null;
            });
            ops.afterNextForce(() -> {
                throw new IllegalStateException("Flush failure after COMMIT append");
            });
            assertThrows(IllegalStateException.class, () -> mgr.commit(txB));
            assertEquals(TransactionState.IN_DOUBT, txB.getState());
            assertTrue(events.isEmpty());
            assertEquals(LockMode.EXCLUSIVE, mgr.getLockManager().getHeldMode(txB.getId(), RES).orElse(null));
            pool.closeDiscardingDirtyOnFailStop();
        }
    }
}
