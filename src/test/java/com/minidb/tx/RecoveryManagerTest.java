package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void committedTransactionsSurviveWithoutPreCrashFlushAndMissingTxEndIsCompleted() throws IOException {
        Path dbPath = tempDir.resolve("committed.db");
        Path walPath = tempDir.resolve("committed.wal");
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        // Pre-allocate 3 disk pages (0, 1, 2).
        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            assertEquals(1, dm.allocatePage());
            assertEquals(2, dm.allocatePage());
            dm.flush();
        }

        // Log T1 (committed + TX_END), T2 (COMMIT without TX_END), T3 (uncommitted write) via strict pool,
        // then block dirty page writes on close so .db remains stale zeros.
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyStrictBufferPool(8, dm, lm, faults);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), bpm, 1L);
            LockResource r0 = LockResource.table(1);
            LockResource r1 = LockResource.table(2);
            LockResource r2 = LockResource.table(3);

            Transaction t1 = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(t1, r0);
            writeBytes(runtime.mutator(), t1, r0, 0, 10, new byte[]{11, 22, 33});
            runtime.manager().commit(t1);

            // T2 commits cleanly in WAL, while dirty page stays unflushed.
            Transaction t2 = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(t2, r1);
            writeBytes(runtime.mutator(), t2, r1, 1, 20, new byte[]{44, 55});
            runtime.manager().commit(t2);

            // T3 writes uncommitted data on page 2.
            Transaction t3 = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(t3, r2);
            writeBytes(runtime.mutator(), t3, r2, 2, 30, new byte[]{99, 88, 77});

            // Also add T4 with COMMIT and no TX_END directly in WAL on page 1 offset 50.
            long t4Begin = lm.appendBegin(4L);
            long t4Pw = lm.appendPageWrite(4L, t4Begin, 1, 50, new byte[]{0, 0}, new byte[]{66, 77});
            long t4Commit = lm.appendCommit(4L, t4Pw);
            lm.flushTo(t4Commit);

            faults.failWrites = true;
            assertThrows(IOException.class, bpm::close);
        }

        // Verify .db on disk still has zeros before recovery.
        try (DiskManager checkDm = new DiskManager(dbPath)) {
            byte[] page0 = new byte[Constants.PAGE_SIZE];
            checkDm.readPage(0, page0);
            assertEquals(0, page0[10]);
        }

        // First recovery restores T1, T2, T4 and rolls back T3, appending missing TX_END for T4 and T3.
        RecoveryResult result;
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(4, dm, lm)) {
            result = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(5L, result.nextTxnId());
            assertEquals(3, result.committedTransactions());
            assertEquals(1, result.rolledBackTransactions());
            assertTrue(result.redoneRecords() >= 4);
            assertEquals(1, result.undoneRecords());
            assertEquals(2, result.txEndRecordsAppended());

            List<LogRecord> txEnds = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .filter(r -> r.type() == LogRecordType.TX_END).toList();
            assertEquals(4, txEnds.size()); // T1, T2, T3, T4 all ended
        }

        // Verify persisted .db bytes.
        try (DiskManager verifyDm = new DiskManager(dbPath)) {
            assertArrayEquals(new byte[]{11, 22, 33}, readSlice(verifyDm, 0, 10, 3));
            assertArrayEquals(new byte[]{44, 55}, readSlice(verifyDm, 1, 20, 2));
            assertArrayEquals(new byte[]{66, 77}, readSlice(verifyDm, 1, 50, 2));
            assertArrayEquals(new byte[]{0, 0, 0}, readSlice(verifyDm, 2, 30, 3));
        }

        // Second recovery on already-persisted state replays idempotently to identical contents.
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(4, dm, lm)) {
            RecoveryResult second = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(5L, second.nextTxnId());
            assertEquals(0, second.rolledBackTransactions());
            assertEquals(0, second.undoneRecords());
            assertEquals(0, second.txEndRecordsAppended());
            assertArrayEquals(new byte[]{11, 22, 33}, readSlice(dm, 0, 10, 3));
            assertArrayEquals(new byte[]{66, 77}, readSlice(dm, 1, 50, 2));
            assertArrayEquals(new byte[]{0, 0, 0}, readSlice(dm, 2, 30, 3));
        }
    }

    @Test
    void incompleteInterleavedAndSavepointTransactionsUnwindInDescendingGlobalLsnOrder() throws IOException {
        Path dbPath = tempDir.resolve("interleaved_undo.db");
        Path walPath = tempDir.resolve("interleaved_undo.wal");

        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            assertEquals(1, dm.allocatePage());
            byte[] seed0 = new byte[Constants.PAGE_SIZE];
            seed0[0] = 10;
            byte[] seed1 = new byte[Constants.PAGE_SIZE];
            seed1[0] = 20;
            dm.writePage(0, seed0);
            dm.writePage(1, seed1);
            dm.flush();
        }

        try (LogManager lm = LogManager.open(walPath)) {
            // T1 (ACTIVE, multiple writes on page 0)
            long t1b = lm.appendBegin(1L);
            long t1w1 = lm.appendPageWrite(1L, t1b, 0, 0, new byte[]{10}, new byte[]{11});

            // T2 (ACTIVE with repeated rollbackTo savepoint history + subsequent write on page 1)
            long t2b = lm.appendBegin(2L);
            long t2w1 = lm.appendPageWrite(2L, t2b, 1, 0, new byte[]{20}, new byte[]{21});
            long t2w2 = lm.appendPageWrite(2L, t2w1, 1, 4, new byte[]{0}, new byte[]{22});
            long t2clr2 = lm.appendClrPageWrite(2L, t2w2, t2w1, 1, 4, new byte[]{0});

            // T1 writes again at higher LSN than t2clr2
            long t1w2 = lm.appendPageWrite(1L, t1w1, 0, 8, new byte[]{0}, new byte[]{12});

            // T3 (already ABORTING with 1 CLR written and 1 remaining on page 0 offset 16..20)
            long t3b = lm.appendBegin(3L);
            long t3w1 = lm.appendPageWrite(3L, t3b, 0, 16, new byte[]{0}, new byte[]{31});
            long t3w2 = lm.appendPageWrite(3L, t3w1, 0, 20, new byte[]{0}, new byte[]{32});
            long t3abort = lm.appendAbort(3L, t3w2);
            long t3clr2 = lm.appendClrPageWrite(3L, t3abort, t3w1, 0, 20, new byte[]{0});

            // T2 writes again after savepoint rollback
            long t2w3 = lm.appendPageWrite(2L, t2clr2, 1, 12, new byte[]{0}, new byte[]{23});
            lm.flushTo(t2w3);
            assertTrue(t3clr2 > t1w2);
        }

        long preRecoveryNextLsn;
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(4, dm, lm)) {
            preRecoveryNextLsn = lm.getNextLSN();
            RecoveryResult res = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(3, res.rolledBackTransactions());
            assertEquals(5, res.undoneRecords()); // t2w3, t3w1, t1w2, t2w1, t1w1
            assertEquals(3, res.txEndRecordsAppended());

            // T3 must still have only 1 ABORT record; T1 and T2 each gained 1 ABORT.
            List<LogRecord> appended = lm.readRecordsFrom(preRecoveryNextLsn);
            assertEquals(2L, appended.stream().filter(r -> r.type() == LogRecordType.ABORT).count());
            assertEquals(1L, lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .filter(r -> r.txnId() == 3L && r.type() == LogRecordType.ABORT).count());

            // New CLRs must undo t2w3 (txn 2, off 12) -> t3w1 (txn 3, off 16) -> t1w2 (txn 1, off 8)
            // -> t2w1 (txn 2, off 0) -> t1w1 (txn 1, off 0).
            List<LogRecord> newClrs = appended.stream().filter(r -> r.type() == LogRecordType.CLR).toList();
            assertEquals(List.of(2L, 3L, 1L, 2L, 1L), newClrs.stream().map(LogRecord::txnId).toList());
            assertEquals(List.of(12, 16, 8, 0, 0), newClrs.stream().map(LogRecord::offset).toList());

            assertEquals(10, readSlice(dm, 0, 0, 1)[0]);
            assertEquals(0, readSlice(dm, 0, 8, 1)[0]);
            assertEquals(0, readSlice(dm, 0, 16, 1)[0]);
            assertEquals(0, readSlice(dm, 0, 20, 1)[0]);
            assertEquals(20, readSlice(dm, 1, 0, 1)[0]);
            assertEquals(0, readSlice(dm, 1, 4, 1)[0]);
            assertEquals(0, readSlice(dm, 1, 12, 1)[0]);
        }
    }

    @Test
    void pageAllocateCommittedCatchUpAbortedOrphanAndGapRejection() throws IOException {
        // 1. Committed allocation (pageId == pageCount) recreated + aborted allocation leaves zero orphan
        Path dbPath = tempDir.resolve("alloc_recover.db");
        Path walPath = tempDir.resolve("alloc_recover.wal");
        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage()); // bootstrap page 0 only
            dm.flush();
        }
        try (LogManager lm = LogManager.open(walPath)) {
            long b1 = lm.appendBegin(1L);
            long a1 = lm.appendPageAllocate(1L, b1, 1, 1);
            long w1 = lm.appendPageWrite(1L, a1, 1, 4, new byte[]{0, 0}, new byte[]{55, 66});
            long c1 = lm.appendCommit(1L, w1);
            lm.appendTxEnd(1L, c1);

            long b2 = lm.appendBegin(2L);
            long a2 = lm.appendPageAllocate(2L, b2, 2, 2);
            long w2 = lm.appendPageWrite(2L, a2, 2, 8, new byte[]{0, 0}, new byte[]{99, 100});
            lm.flushTo(w2);
        }

        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(4, dm, lm)) {
            assertEquals(1, dm.getPageCount()); // unforced extensions missing before recovery
            RecoveryResult res = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(3, dm.getPageCount()); // pages 1 and 2 materialized, never shrunk
            assertEquals(2, res.undoneRecords()); // w2 (CLR_PW) + a2 (CLR_PA)

            assertArrayEquals(new byte[]{55, 66}, readSlice(dm, 1, 4, 2));
            byte[] orphanPage2 = new byte[Constants.PAGE_SIZE];
            dm.readPage(2, orphanPage2);
            assertArrayEquals(new byte[Constants.PAGE_SIZE], orphanPage2);

            List<LogRecord> clrs = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .filter(r -> r.type() == LogRecordType.CLR).toList();
            assertEquals(2, clrs.size());
            assertEquals(2, clrs.get(0).pageId());
            assertEquals(Constants.INVALID_PAGE_ID, clrs.get(1).pageId());
        }

        // 2. Allocation gap rejects recovery cleanly
        Path gapDb = tempDir.resolve("alloc_gap.db");
        Path gapWal = tempDir.resolve("alloc_gap.wal");
        try (DiskManager dm = new DiskManager(gapDb)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }
        try (LogManager lm = LogManager.open(gapWal)) {
            long b = lm.appendBegin(1L);
            long a1 = lm.appendPageAllocate(1L, b, 1, 1);
            lm.appendPageAllocate(1L, a1, 3, 3); // gap skipping page 2
        }
        try (DiskManager dm = new DiskManager(gapDb);
             LogManager lm = LogManager.open(gapWal);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            assertThrows(IOException.class, () -> RecoveryManager.recover(dm, bpm, lm));
            assertEquals(1, dm.getPageCount());
        }
    }

    @Test
    void nextTxnIdHandoffToTxRuntimeRemainsCollisionFreeAcrossMultipleRestarts() throws IOException {
        Path dbPath = tempDir.resolve("multi_restart.db");
        Path walPath = tempDir.resolve("multi_restart.wal");
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }

        // Session 1: commit txn 1, leave txn 2 uncommitted without flushing pages
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyStrictBufferPool(4, dm, lm, faults);
            TxRuntime rt1 = TxRuntime.create(lm, new LockManager(), bpm, 1L);
            LockResource res = LockResource.table(1);

            Transaction t1 = rt1.manager().begin(true);
            assertEquals(1L, t1.getId().value());
            rt1.manager().acquireExclusiveLock(t1, res);
            writeBytes(rt1.mutator(), t1, res, 0, 0, new byte[]{10});
            rt1.manager().commit(t1);

            Transaction t2 = rt1.manager().begin(true);
            assertEquals(2L, t2.getId().value());
            rt1.manager().acquireExclusiveLock(t2, res);
            writeBytes(rt1.mutator(), t2, res, 0, 4, new byte[]{20});

            faults.failWrites = true;
            assertThrows(IOException.class, bpm::close);
        }

        // Recovery 1 -> Session 2 (must issue txnId >= 3)
        faults.reset();
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyStrictBufferPool(4, dm, lm, faults);
            RecoveryResult r1 = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(3L, r1.nextTxnId());

            TxRuntime rt2 = TxRuntime.create(lm, new LockManager(), bpm, r1.nextTxnId());
            LockResource res = LockResource.table(1);

            Transaction t3 = rt2.manager().begin(true);
            assertEquals(3L, t3.getId().value());
            rt2.manager().acquireExclusiveLock(t3, res);
            writeBytes(rt2.mutator(), t3, res, 0, 8, new byte[]{30});
            rt2.manager().commit(t3);

            Transaction t4 = rt2.manager().begin(true);
            assertEquals(4L, t4.getId().value());
            rt2.manager().acquireExclusiveLock(t4, res);
            writeBytes(rt2.mutator(), t4, res, 0, 12, new byte[]{40});

            faults.failWrites = true;
            assertThrows(IOException.class, bpm::close);
        }

        // Recovery 2 -> Session 3 (must issue txnId >= 5 and preserve T1 + T3 commits)
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(4, dm, lm)) {
            RecoveryResult r2 = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(5L, r2.nextTxnId());
            assertEquals(10, readSlice(dm, 0, 0, 1)[0]);
            assertEquals(0, readSlice(dm, 0, 4, 1)[0]);
            assertEquals(30, readSlice(dm, 0, 8, 1)[0]);
            assertEquals(0, readSlice(dm, 0, 12, 1)[0]);

            TxRuntime rt3 = TxRuntime.create(lm, new LockManager(), bpm, r2.nextTxnId());
            Transaction t5 = rt3.manager().begin(true);
            assertEquals(5L, t5.getId().value());
            rt3.manager().commit(t5);
        }
    }

    private static void writeBytes(
            TxPageMutator mutator,
            Transaction tx,
            LockResource resource,
            int pageId,
            int offset,
            byte[] data
    ) throws IOException {
        mutator.mutate(tx, resource, pageId, page -> {
            System.arraycopy(data, 0, page.getData(), offset, data.length);
            return null;
        });
    }

    private static byte[] readSlice(DiskManager dm, int pageId, int offset, int length) throws IOException {
        byte[] page = new byte[Constants.PAGE_SIZE];
        dm.readPage(pageId, page);
        byte[] out = new byte[length];
        System.arraycopy(page, offset, out, 0, length);
        return out;
    }
}
