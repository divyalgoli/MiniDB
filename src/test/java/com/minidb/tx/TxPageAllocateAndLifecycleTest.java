package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.SlottedPage;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TxPageAllocateAndLifecycleTest {

    private static final LockResource RESOURCE = LockResource.table(1);

    @TempDir
    Path tempDir;

    @Test
    void allocateLogsAndForcesWalBeforeExtendingDiskAndSupportsCommit() throws Exception {
        Path db = tempDir.resolve("alloc_ok.db");
        Path wal = tempDir.resolve("alloc_ok.wal");
        int allocatedPageId;
        long allocLsn;
        long writeLsn;

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);

            AllocationResult<Integer> result = runtime.mutator().allocate(tx, RESOURCE, scratch -> {
                SlottedPage.init(scratch);
                return scratch.getPageId();
            });
            allocatedPageId = result.pageId();
            allocLsn = result.allocLSN();
            writeLsn = result.writeLSN().orElseThrow();

            assertEquals(0, allocatedPageId);
            assertEquals(1, dm.getPageCount());
            assertTrue(lm.getFlushedLSN() > allocLsn, "PAGE_ALLOCATE must be forced before physical allocation");
            assertEquals(LogRecordType.PAGE_ALLOCATE, lm.readRecord(allocLsn).type());
            assertEquals(LogRecordType.PAGE_WRITE, lm.readRecord(writeLsn).type());
            runtime.manager().commit(tx);
            pool.close();
        }

        // Reopen with strict recovery + verify initialized SlottedPage persisted.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, recovered.committedTransactions());
            assertEquals(1, dm.getPageCount());

            Page p = pool.fetchPage(allocatedPageId);
            p.lockRead();
            try {
                assertEquals(Constants.INVALID_PAGE_ID, SlottedPage.open(p).getNextPageId());
            } finally {
                p.unlockRead();
                pool.unpinPage(allocatedPageId, false);
            }
            pool.close();
        }
    }

    @Test
    void bufferPoolFullAbortsAllocationBeforeLoggingToWal() throws Exception {
        Path db = tempDir.resolve("alloc_full.db");
        Path wal = tempDir.resolve("alloc_full.wal");
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager boot = BufferPoolManager.forBootstrap(1, dm, lm);
            Page initial = boot.newPage();
            boot.unpinPage(initial.getPageId(), false);
            boot.completeBootstrap();
            Page pinned = boot.fetchPage(0); // occupies the sole frame

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), boot, 1L);
            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);
            long beforeNextLsn = lm.getNextLSN();

            assertThrows(BufferPoolFullException.class,
                    () -> runtime.mutator().allocate(tx, RESOURCE, scratch -> null));

            assertEquals(beforeNextLsn, lm.getNextLSN());
            assertEquals(1, dm.getPageCount());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertFalse(runtime.manager().isFailStop());

            boot.unpinPage(pinned.getPageId(), false);
            runtime.manager().commit(tx);
            boot.close();
        }
    }

    @Test
    void cleanWalAppendFailureLeavesTransactionActiveAndDatabaseUnextended() throws Exception {
        Path db = tempDir.resolve("alloc_append_clean.db");
        Path wal = tempDir.resolve("alloc_append_clean.wal");
        TxPageMutatorFixture.Ops ops = new TxPageMutatorFixture.Ops();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal, ops)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);
            long beforeLastLsn = tx.getLastLSN();

            ops.nextWriteFailure = new IOException("Simulated append I/O failure");
            assertThrows(IOException.class, () -> runtime.mutator().allocate(tx, RESOURCE));

            assertEquals(0, dm.getPageCount());
            assertEquals(beforeLastLsn, tx.getLastLSN());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertFalse(runtime.manager().isFailStop());

            // Subsequent allocation succeeds cleanly.
            AllocationResult<Void> ok = runtime.mutator().allocate(tx, RESOURCE);
            assertEquals(0, ok.pageId());
            runtime.manager().commit(tx);
            pool.close();
        }
    }

    @Test
    void walForceFailureAfterAppendFailStopsWithoutExtendingDatabaseAndRecoversCleanly() throws Exception {
        Path db = tempDir.resolve("alloc_force_fail.db");
        Path wal = tempDir.resolve("alloc_force_fail.wal");
        TxPageMutatorFixture.Ops ops = new TxPageMutatorFixture.Ops();

        TransactionId retainedId;
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal, ops)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Transaction tx = runtime.manager().begin(true);
            retainedId = tx.getId();
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);

            // Let PAGE_ALLOCATE append succeed, then simulate failure right before flush completes.
            ops.afterNextForce(() -> {
                throw new IllegalStateException("Simulated WAL force error");
            });

            assertThrows(IllegalStateException.class, () -> runtime.mutator().allocate(tx, RESOURCE));

            assertEquals(0, dm.getPageCount(), "DiskManager.allocatePage must not run when WAL force fails");
            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertTrue(runtime.manager().isFailStop());
            assertTrue(runtime.manager().isTransactionRegistered(retainedId));
            assertEquals(LockMode.EXCLUSIVE,
                    runtime.manager().getLockManager().getHeldMode(retainedId, RESOURCE).orElseThrow());
            assertTrue(runtime.manager().currentTransaction().isEmpty());
            pool.closeDiscardingDirtyOnFailStop();
        }

        // Restart recovery sees durable PAGE_ALLOCATE(pageId=0) + 0-page .db, extends & compensates cleanly.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, dm.getPageCount());
            assertEquals(1, recovered.rolledBackTransactions());
            assertEquals(1, recovered.undoneRecords());
            pool.close();
        }
    }

    @Test
    void physicalAllocateFailureAfterWalForceFailStopsAndRecoversCleanly() throws Exception {
        Path db = tempDir.resolve("alloc_disk_fail.db");
        Path wal = tempDir.resolve("alloc_disk_fail.wal");
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = StorageTestSupport.newFaultyStrictBufferPool(2, dm, lm, faults);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);

            faults.failAllocates = true;
            assertThrows(IOException.class, () -> runtime.mutator().allocate(tx, RESOURCE));

            assertEquals(0, dm.getPageCount());
            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertTrue(runtime.manager().isFailStop());
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, dm.getPageCount());
            assertEquals(1, recovered.rolledBackTransactions());
            assertEquals(1, recovered.undoneRecords());
            pool.close();
        }
    }

    @Test
    void crashBetweenWalForceAndPhysicalAllocationRecoversContinuity() throws Exception {
        Path db = tempDir.resolve("alloc_crash_window.db");
        Path wal = tempDir.resolve("alloc_crash_window.wal");
        Path crashDb = tempDir.resolve("alloc_crash_window_copy.db");
        Path crashWal = tempDir.resolve("alloc_crash_window_copy.wal");

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Transaction tx = runtime.manager().begin(true);
            long allocLsn = runtime.manager().logPageAllocate(tx, 0, 0);
            lm.flushTo(allocLsn);

            Files.copy(db, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(wal, crashWal, StandardCopyOption.REPLACE_EXISTING);
            pool.close();
        }

        try (DiskManager dm = new DiskManager(crashDb);
             LogManager lm = LogManager.open(crashWal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, dm.getPageCount());
            assertEquals(1, recovered.redoneRecords());
            assertEquals(1, recovered.undoneRecords());

            // Subsequent allocation preserves continuity (pageId == 1, prevPageCount == 1).
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, recovered.nextTxnId());
            Transaction tx2 = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx2, RESOURCE);
            AllocationResult<Void> next = runtime.mutator().allocate(tx2, RESOURCE);
            assertEquals(1, next.pageId());
            runtime.manager().commit(tx2);
            pool.close();
        }
    }

    @Test
    void rollbackReconcilerRunsOutsideCheckpointBarrierAndBeforeUnlock() throws Exception {
        Path db = tempDir.resolve("reconciler.db");
        Path wal = tempDir.resolve("reconciler.wal");
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            List<String> events = new ArrayList<>();
            AtomicReference<Transaction> seenTx = new AtomicReference<>();
            runtime.manager().addRollbackReconciler((tx, full) -> {
                seenTx.set(tx);
                assertEquals(0, runtime.manager().getCheckpointBarrierReadHoldCount());
                assertEquals(LockMode.EXCLUSIVE,
                        runtime.manager().getLockManager().getHeldMode(tx.getId(), RESOURCE).orElse(null));
                events.add("reconcile:" + full);
            });

            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);
            AllocationResult<Void> alloc = runtime.mutator().allocate(tx, RESOURCE, scratch -> {
                scratch.getData()[0] = 77;
                return null;
            });
            long savepoint = tx.getLastLSN();
            runtime.mutator().mutate(tx, RESOURCE, alloc.pageId(), scratch -> {
                scratch.getData()[0] = 88;
                return null;
            });

            runtime.manager().rollbackTo(tx, savepoint);
            assertEquals(List.of("reconcile:false"), events);
            assertEquals(LockMode.EXCLUSIVE,
                    runtime.manager().getLockManager().getHeldMode(tx.getId(), RESOURCE).orElseThrow());

            runtime.manager().rollback(tx);
            assertEquals(List.of("reconcile:false", "reconcile:true"), events);
            assertEquals(tx, seenTx.get());
            assertTrue(runtime.manager().getLockManager().getHeldMode(tx.getId(), RESOURCE).isEmpty());
            pool.close();
        }
    }

    @Test
    void shutdownGateRejectsActiveTransactionsAndFailStopCloseDiscardsDirtyFrames() throws Exception {
        Path db = tempDir.resolve("shutdown_gate.db");
        Path wal = tempDir.resolve("shutdown_gate.wal");
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, RESOURCE);
            AllocationResult<Void> alloc = runtime.mutator().allocate(tx, RESOURCE, scratch -> {
                scratch.getData()[0] = 55;
                return null;
            });
            assertThrows(IllegalStateException.class, runtime.manager()::beginShutdown);

            runtime.manager().commit(tx);
            assertFalse(runtime.manager().beginShutdown());
            assertThrows(IllegalStateException.class, () -> runtime.manager().begin(false));
            runtime.manager().cancelShutdown();

            // Fail-stop with dirty pinned frame discards dirty contents on closeDiscardingDirtyOnFailStop().
            Transaction tx2 = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx2, RESOURCE);
            Page pinned = pool.fetchPage(alloc.pageId());
            runtime.mutator().mutate(tx2, RESOURCE, alloc.pageId(), scratch -> {
                scratch.getData()[0] = 99;
                return null;
            });
            runtime.manager().enterFailStopShutdown();
            assertTrue(runtime.manager().beginShutdown());
            pool.closeDiscardingDirtyOnFailStop();
            assertNotEquals(99, pinned.getData()[0]); // frame reset; disk still has committed 55 or 0
            assertTrue(pool.isClosed());
        }
    }
}
