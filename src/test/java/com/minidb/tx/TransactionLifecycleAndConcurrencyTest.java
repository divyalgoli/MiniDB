package com.minidb.tx;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransactionLifecycleAndConcurrencyTest {

    @TempDir
    Path tempDir;

    @Test
    void commitSuccessAndThreadOwnershipValidation() throws Exception {
        Path walPath = tempDir.resolve("lifecycle_commit.wal");
        FaultyWalOps ops = new FaultyWalOps();
        LockManager lockMgr = new LockManager();

        long commitLsn;
        try (LogManager lm = LogManager.open(walPath, ops)) {
            TransactionManager tm = new TransactionManager(lm, lockMgr);

            Transaction tx = tm.begin(true);
            assertSame(tx, tm.requireActiveTransaction());
            assertTrue(tx.isExplicit());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertThrows(TransactionException.class, () -> tm.begin(true)); // no nested txns

            LockResource tbl = LockResource.table(1);
            tm.acquireExclusiveLock(tx, tbl);
            long pwLsn = tm.logPageWrite(tx, 2, 16, new byte[]{1, 2}, new byte[]{3, 4});
            assertEquals(pwLsn, tx.getLastLSN());

            // Cross-thread completion/mutation attempts must fail without altering owner session or tx state.
            try (ExecutorService otherThread = Executors.newSingleThreadExecutor()) {
                Future<?> crossCommit = otherThread.submit(() -> {
                    assertThrows(TransactionException.class, () -> tm.commit(tx));
                    assertThrows(TransactionException.class, () -> tm.rollback(tx));
                    assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, tx.getBeginLSN()));
                    assertThrows(TransactionException.class, () -> tm.acquireSharedLock(tx, tbl));
                    assertThrows(TransactionException.class, () ->
                            tm.logPageWrite(tx, 2, 0, new byte[1], new byte[1]));
                    assertTrue(tm.currentTransaction().isEmpty());
                });
                crossCommit.get(5, TimeUnit.SECONDS);
            }
            assertSame(tx, tm.requireActiveTransaction());
            assertEquals(TransactionState.ACTIVE, tx.getState());

            ops.forceCount.set(0);
            tm.commit(tx);
            commitLsn = pwLsn + LogRecord.MIN_WAL_RECORD_SIZE + 16; // pw1 size: 48+12+2+2 = 64
            assertEquals(TransactionState.COMMITTED, tx.getState());
            assertTrue(ops.forceCount.get() >= 1);
            assertTrue(tm.currentTransaction().isEmpty());
            assertTrue(tm.activeTransactionSnapshot().isEmpty());
            assertTrue(lockMgr.getHeldResources(tx.getId()).isEmpty());
            assertThrows(TransactionException.class, () -> tm.commit(tx));

            List<LogRecord> records = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN);
            assertEquals(List.of(LogRecordType.BEGIN, LogRecordType.PAGE_WRITE, LogRecordType.COMMIT, LogRecordType.TX_END),
                    records.stream().map(LogRecord::type).toList());
            assertEquals(commitLsn, records.get(2).lsn());
        }
    }

    @Test
    void separatedCommitFailureCasesPreserveInvariantsAndLocks() throws IOException {
        LockResource t1 = LockResource.table(1);

        // Case A1: Confirmed unpublished COMMIT (appendCommit throws IOException, WAL tail cleaned cleanly)
        Path caseA1Wal = tempDir.resolve("commit_case_a1.wal");
        FaultyWalOps opsA1 = new FaultyWalOps();
        LockManager lmA1 = new LockManager();
        try (LogManager lm = LogManager.open(caseA1Wal, opsA1)) {
            List<LogRecord> undone = new ArrayList<>();
            UndoRecordHandler handler = recordingHandler(undone);
            TransactionManager tm = new TransactionManager(lm, lmA1, 1L, handler);

            AtomicInteger barrierHoldsDuringUnlock = new AtomicInteger(-1);
            lmA1.setBeforeUnlockAllHook(id -> barrierHoldsDuringUnlock.set(tm.getCheckpointBarrierReadHoldCount()));

            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 8, new byte[]{1, 2}, new byte[]{9, 9});

            opsA1.failWriteWhenType = LogRecordType.COMMIT;
            IOException thrown = assertThrows(IOException.class, () -> tm.commit(tx));
            assertEquals(0, thrown.getSuppressed().length);
            assertEquals(0, barrierHoldsDuringUnlock.get(), "Barrier readLock must be released before unlockAll");
            assertEquals(TransactionState.ABORTED, tx.getState());
            assertEquals(1, undone.size());
            assertFalse(tm.isFailStop());
            assertFalse(lm.isUnusable());
            assertTrue(lmA1.getHeldResources(tx.getId()).isEmpty());
            assertTrue(tm.currentTransaction().isEmpty());
            assertTrue(tm.activeTransactionSnapshot().isEmpty());

            List<LogRecordType> types = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .map(LogRecord::type).toList();
            assertEquals(List.of(LogRecordType.BEGIN, LogRecordType.PAGE_WRITE, LogRecordType.ABORT,
                    LogRecordType.CLR, LogRecordType.TX_END), types);
        }

        // Case A2: Confirmed unpublished COMMIT + rollback failure -> primary IOException + suppressed + failStop
        Path caseA2Wal = tempDir.resolve("commit_case_a2.wal");
        FaultyWalOps opsA2 = new FaultyWalOps();
        LockManager lmA2 = new LockManager();
        try (LogManager lm = LogManager.open(caseA2Wal, opsA2)) {
            UndoRecordHandler failingHandler = (tx, rec, pub) -> {
                throw new IOException("Undo handler failure during Case A rollback");
            };
            TransactionManager tm = new TransactionManager(lm, lmA2, 1L, failingHandler);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 8, new byte[]{1}, new byte[]{2});

            opsA2.failWriteWhenType = LogRecordType.COMMIT;
            IOException primary = assertThrows(IOException.class, () -> tm.commit(tx));
            assertEquals(1, primary.getSuppressed().length);
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertEquals(Set.of(t1), lmA2.getHeldResources(tx.getId())); // locks retained!
            assertTrue(tm.currentTransaction().isEmpty());
        }

        // Case Uncertain COMMIT: appendCommit fails AND truncate fails -> LogManager unusable -> IN_DOUBT, no rollback!
        Path uncertainWal = tempDir.resolve("commit_uncertain.wal");
        FaultyWalOps opsUncertain = new FaultyWalOps();
        LockManager lmUncertain = new LockManager();
        try (LogManager lm = LogManager.open(uncertainWal, opsUncertain)) {
            AtomicBoolean undoCalled = new AtomicBoolean(false);
            TransactionManager tm = new TransactionManager(lm, lmUncertain, 1L, (tx, rec, pub) -> {
                undoCalled.set(true);
                return pub.publishClr(tx, rec);
            });
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 8, new byte[]{1}, new byte[]{2});

            opsUncertain.failWriteWhenType = LogRecordType.COMMIT;
            opsUncertain.failTruncate = true;
            assertThrows(IOException.class, () -> tm.commit(tx));
            assertFalse(undoCalled.get(), "Uncertain COMMIT must never enter rollback");
            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(lm.isUnusable());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertEquals(Set.of(t1), lmUncertain.getHeldResources(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
        }

        // Case B: appendCommit succeeds, flushTo(commitLsn) throws -> IN_DOUBT + failStop, locks retained, no rollback
        Path caseBWal = tempDir.resolve("commit_case_b.wal");
        FaultyWalOps opsB = new FaultyWalOps();
        LockManager lmB = new LockManager();
        try (LogManager lm = LogManager.open(caseBWal, opsB)) {
            AtomicBoolean undoCalled = new AtomicBoolean(false);
            TransactionManager tm = new TransactionManager(lm, lmB, 1L, (tx, rec, pub) -> {
                undoCalled.set(true);
                return pub.publishClr(tx, rec);
            });
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 8, new byte[]{1}, new byte[]{2});

            opsB.failNextForce = true;
            assertThrows(IOException.class, () -> tm.commit(tx));
            assertFalse(undoCalled.get());
            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertEquals(Set.of(t1), lmB.getHeldResources(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
        }

        // Case C: flushTo(commitLsn) succeeds, appendTxEnd fails cleanly -> COMMITTED, absent from snapshot, unlocked!
        Path caseCWal = tempDir.resolve("commit_case_c.wal");
        FaultyWalOps opsC = new FaultyWalOps();
        LockManager lmC = new LockManager();
        try (LogManager lm = LogManager.open(caseCWal, opsC)) {
            TransactionManager tm = new TransactionManager(lm, lmC);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);

            opsC.failWriteWhenType = LogRecordType.TX_END;
            tm.commit(tx);
            assertEquals(TransactionState.COMMITTED, tx.getState());
            assertFalse(tm.isFailStop());
            assertFalse(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.activeTransactionSnapshot().isEmpty());
            assertTrue(lmC.getHeldResources(tx.getId()).isEmpty());
            assertTrue(tm.currentTransaction().isEmpty());
        }
    }

    @Test
    void missingPhysicalHandlerPreflightsWithoutAppendingRollbackRecords() throws IOException {
        LockResource t1 = LockResource.table(1);

        // 1. Two-arg TransactionManager: PAGE_WRITE detected in preflight before writing ABORT/CLR/TX_END
        Path pwWal = tempDir.resolve("missing_handler_pw.wal");
        LockManager lockPw = new LockManager();
        try (LogManager lm = LogManager.open(pwWal)) {
            TransactionManager tm = new TransactionManager(lm, lockPw);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});
            long preRollbackNextLsn = lm.getNextLSN();
            long preRollbackTail = lm.getCleanTailFilePos();

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertEquals(preRollbackNextLsn, lm.getNextLSN());
            assertEquals(preRollbackTail, lm.getCleanTailFilePos());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lockPw.getHeldResources(tx.getId()));
            assertThrows(IllegalStateException.class, () -> tm.begin(false));
        }

        // 2. Two-arg TransactionManager: PAGE_ALLOCATE detected in preflight before writing ABORT/CLR/TX_END
        Path allocWal = tempDir.resolve("missing_handler_alloc.wal");
        LockManager lockAlloc = new LockManager();
        try (LogManager lm = LogManager.open(allocWal)) {
            TransactionManager tm = new TransactionManager(lm, lockAlloc);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageAllocate(tx, 1, 1);
            long preNextLsn = lm.getNextLSN();

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertEquals(preNextLsn, lm.getNextLSN());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertEquals(Set.of(t1), lockAlloc.getHeldResources(tx.getId()));
        }

        // 3. rollbackTo detects mutation within undo range, succeeds when mutation precedes savepoint, & empty zero-mutation rollback works
        Path savepointNoHandlerWal = tempDir.resolve("missing_handler_savepoint.wal");
        LockManager lockSp = new LockManager();
        try (LogManager lm = LogManager.open(savepointNoHandlerWal)) {
            TransactionManager tm = new TransactionManager(lm, lockSp);
            Transaction tx = tm.begin(true);
            long pwLsn = tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            // Mutation is BEFORE savepoint pwLsn (empty range): allowed cleanly without UndoRecordHandler!
            tm.rollbackTo(tx, pwLsn);
            assertEquals(TransactionState.ACTIVE, tx.getState());

            // Mutation AFTER savepoint: detected in preflight and fails safely before any CLR write.
            tm.logPageWrite(tx, 1, 0, new byte[]{3}, new byte[]{4});
            long beforeFailNext = lm.getNextLSN();
            assertThrows(IllegalStateException.class, () -> tm.rollbackTo(tx, pwLsn));
            assertEquals(beforeFailNext, lm.getNextLSN());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
        }

        Path zeroMutationWal = tempDir.resolve("zero_mutation_rollback.wal");
        LockManager lockZero = new LockManager();
        try (LogManager lm = LogManager.open(zeroMutationWal)) {
            TransactionManager tm = new TransactionManager(lm, lockZero);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.rollback(tx);
            assertEquals(TransactionState.ABORTED, tx.getState());
            assertFalse(tm.isFailStop());
            assertTrue(lockZero.getHeldResources(tx.getId()).isEmpty());
            assertTrue(tm.currentTransaction().isEmpty());
        }
    }

    @Test
    void savepointAncestryClrSkippingAndPreflightIoFailures() throws IOException {
        Path walPath = tempDir.resolve("savepoint_clr_preflight.wal");
        FaultyWalOps ops = new FaultyWalOps();
        LockManager lockMgr = new LockManager();

        try (LogManager lm = LogManager.open(walPath, ops)) {
            List<LogRecord> undone = new ArrayList<>();
            UndoRecordHandler handler = recordingHandler(undone);
            TransactionManager tm = new TransactionManager(lm, lockMgr, 1L, handler);

            Transaction foreignTx = tm.begin(true);
            long foreignLsn = tm.logPageWrite(foreignTx, 0, 0, new byte[]{5}, new byte[]{6});
            tm.commit(foreignTx);

            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, LockResource.table(1));
            long stmt1Lsn = tm.logPageWrite(tx, 1, 0, new byte[]{1}, new byte[]{2});
            long stmt2Lsn1 = tm.logPageWrite(tx, 1, 10, new byte[]{3}, new byte[]{4});
            long stmt2Lsn2 = tm.logPageAllocate(tx, 2, 2);

            // Invalid savepoints rejected cleanly with WAL & tx state untouched
            long snapNext = lm.getNextLSN();
            assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, foreignLsn));
            assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, stmt2Lsn1 + 8)); // mid-record
            assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, LogSequenceNumber.INVALID_LSN));
            assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, snapNext + 64)); // future
            assertEquals(snapNext, lm.getNextLSN());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(stmt2Lsn2, tx.getLastLSN());

            // Empty rollbackTo at current lastLSN writes 0 WAL records
            tm.rollbackTo(tx, stmt2Lsn2);
            assertEquals(snapNext, lm.getNextLSN());

            // Statement 2 rollbackTo(stmt1Lsn) reverses stmt2Lsn2 -> stmt2Lsn1 while keeping stmt1Lsn!
            tm.rollbackTo(tx, stmt1Lsn);
            assertEquals(List.of(stmt2Lsn2, stmt2Lsn1), undone.stream().map(LogRecord::lsn).toList());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(LogRecordType.CLR, lm.readRecord(tx.getLastLSN()).type());

            // Already-undone stmt2Lsn1 is no longer an ancestor in the live undo chain!
            assertThrows(TransactionException.class, () -> tm.rollbackTo(tx, stmt2Lsn1));

            // Statement 3 followed by full rollback must skip Statement 2 via CLR.undoNextLSN and undo Statement 3 & Statement 1!
            undone.clear();
            long stmt3Lsn = tm.logPageWrite(tx, 3, 0, new byte[]{7}, new byte[]{8});
            tm.rollback(tx);
            assertEquals(List.of(stmt3Lsn, stmt1Lsn), undone.stream().map(LogRecord::lsn).toList());
            assertEquals(TransactionState.ABORTED, tx.getState());
            assertTrue(lockMgr.getHeldResources(tx.getId()).isEmpty());
        }

        // Preflight read IOException fails stop cleanly without losing locks or continuing undo
        Path ioFailWal = tempDir.resolve("preflight_io_fail.wal");
        FaultyWalOps ioOps = new FaultyWalOps();
        LockManager ioLocks = new LockManager();
        try (LogManager lm = LogManager.open(ioFailWal, ioOps)) {
            TransactionManager tm = new TransactionManager(lm, ioLocks, 1L, recordingHandler(new ArrayList<>()));
            Transaction tx = tm.begin(true);
            LockResource res = LockResource.table(1);
            tm.acquireExclusiveLock(tx, res);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            ioOps.failNextRead = true;
            assertThrows(IOException.class, () -> tm.rollback(tx));
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertEquals(Set.of(res), ioLocks.getHeldResources(tx.getId()));
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
        }

        // Preflight structural corruption (foreign record in tx chain) enters fail-stop with locks retained
        Path corruptChainWal = tempDir.resolve("preflight_corrupt_chain.wal");
        LockManager corruptLocks = new LockManager();
        try (LogManager lm = LogManager.open(corruptChainWal)) {
            TransactionManager tm = new TransactionManager(lm, corruptLocks, 1L, recordingHandler(new ArrayList<>()));
            Transaction tOther = tm.begin(true);
            long otherLsn = tm.logPageWrite(tOther, 0, 0, new byte[]{1}, new byte[]{2});
            tm.commit(tOther);

            Transaction tVictim = tm.begin(true);
            LockResource res = LockResource.table(2);
            tm.acquireExclusiveLock(tVictim, res);
            // Force a corrupt lastLSN pointing to tOther's WAL record via package-private helper!
            tVictim.setLastLSN(otherLsn);
            assertThrows(IllegalStateException.class, () -> tm.rollback(tVictim));
            assertEquals(TransactionState.ABORT_FAILED, tVictim.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tVictim.getId()));
            assertEquals(Set.of(res), corruptLocks.getHeldResources(tVictim.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
        }
    }

    @Test
    void deadlockVictimAutoRollbackAndContinuousCheckpointBarrierCoordination() throws Exception {
        // 1. Deadlock victim auto-rollback on owner thread
        Path dlWal = tempDir.resolve("deadlock_victim_auto.wal");
        LockManager lockMgr = new LockManager();
        try (LogManager lm = LogManager.open(dlWal)) {
            List<LogRecord> undone = new ArrayList<>();
            TransactionManager tm = new TransactionManager(lm, lockMgr, 1L, recordingHandler(undone));
            LockResource r1 = LockResource.table(1);
            LockResource r2 = LockResource.table(2);

            Transaction t1 = tm.begin(true);
            tm.acquireExclusiveLock(t1, r1);
            tm.logPageWrite(t1, 0, 0, new byte[]{1}, new byte[]{2});

            CountDownLatch t2HoldingR2 = new CountDownLatch(1);
            AtomicReference<Transaction> t2Ref = new AtomicReference<>();

            try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
                Future<Void> t2Future = pool.submit(() -> {
                    Transaction t2 = tm.begin(true);
                    t2Ref.set(t2);
                    tm.acquireExclusiveLock(t2, r2);
                    tm.logPageWrite(t2, 1, 0, new byte[]{3}, new byte[]{4});
                    t2HoldingR2.countDown();

                    // Wait until t1 has queued waiting for r2 before triggering cycle t2 -> t1 -> t2.
                    while (!lockMgr.hasQueuedWaiters(r2)) {
                        Thread.onSpinWait();
                    }

                    assertThrows(DeadlockException.class, () -> tm.acquireExclusiveLock(t2, r1));
                    assertEquals(TransactionState.ABORTED, t2.getState());
                    assertTrue(lockMgr.getHeldResources(t2.getId()).isEmpty());
                    assertTrue(tm.currentTransaction().isEmpty());
                    return null;
                });

                assertTrue(t2HoldingR2.await(5, TimeUnit.SECONDS));
                // t1 queues on r2 -> unblocked automatically when victim t2 rolls back and unlocks r2!
                tm.acquireExclusiveLock(t1, r2);
                t2Future.get(5, TimeUnit.SECONDS);

                assertEquals(1, undone.size());
                assertEquals(t2Ref.get().getId().value(), undone.getFirst().txnId());
                tm.commit(t1);
                assertEquals(TransactionState.COMMITTED, t1.getState());
            }
        }

        // 2. Continuous checkpoint barrier holds readLock across preflight AND undo, then releases before unlockAll
        CountDownLatch workerInUndo = new CountDownLatch(1);
        CountDownLatch resumeWorkerUndo = new CountDownLatch(1);
        UndoRecordHandler workerHandler = (txW, recW, pub) -> {
            if (txW.getId().value() == 2L) {
                workerInUndo.countDown();
                try {
                    assertTrue(resumeWorkerUndo.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IOException(ex);
                }
            }
            return pub.publishClr(txW, recW);
        };

        try (LogManager lm2 = LogManager.open(tempDir.resolve("barrier_exact.wal"))) {
            LockManager locks2 = new LockManager();
            AtomicInteger holdAtUnlock = new AtomicInteger(-1);
            TransactionManager tm2 = new TransactionManager(lm2, locks2, 1L, workerHandler);
            locks2.setBeforeUnlockAllHook(id -> holdAtUnlock.set(tm2.getCheckpointBarrierReadHoldCount()));

            Transaction idleMain = tm2.begin(true); // tx-1 paused idle between statements
            long idleWriteLsn = tm2.logPageWrite(idleMain, 0, 0, new byte[]{1}, new byte[]{2});

            try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                Future<Void> rollbackWorker = pool.submit(() -> {
                    Transaction workerTx = tm2.begin(true); // tx-2
                    tm2.acquireExclusiveLock(workerTx, LockResource.table(7));
                    tm2.logPageWrite(workerTx, 1, 0, new byte[]{8}, new byte[]{9});
                    tm2.rollback(workerTx);
                    return null;
                });

                assertTrue(workerInUndo.await(5, TimeUnit.SECONDS));

                // Checkpoint writeLock blocks continuously across preflight+undo even though idleMain is paused!
                Future<Long> ckptFuture = pool.submit(() ->
                        tm2.withCheckpointWriteLock(() -> lm2.appendCheckpointEnd(tm2.activeTransactionSnapshot()))
                );
                while (!tm2.hasQueuedCheckpointBarrierThreads()) {
                    Thread.onSpinWait();
                }
                assertFalse(ckptFuture.isDone());

                resumeWorkerUndo.countDown();
                rollbackWorker.get(5, TimeUnit.SECONDS);
                ckptFuture.get(5, TimeUnit.SECONDS);

                assertEquals(0, holdAtUnlock.get(), "Barrier readLock must reach 0 before unlockAll()");
                // Paused idleMain did not stall checkpoint once worker finished; snapshot had only idleMain!
                assertEquals(1, tm2.activeTransactionSnapshot().size());
                assertEquals(idleWriteLsn, tm2.activeTransactionSnapshot().getFirst().lastLSN());
                assertEquals(idleMain.getBeginLSN(), tm2.minActiveBeginLSN());

                tm2.commit(idleMain);
            }
        }

        // Also verify failure after ClrPublisher publishes CLR enters fail-stop without dropping published CLR
        Path postClrWal = tempDir.resolve("post_clr_fail.wal");
        LockManager postClrLocks = new LockManager();
        try (LogManager lm = LogManager.open(postClrWal)) {
            AtomicInteger clrCount = new AtomicInteger(0);
            UndoRecordHandler failAfterPublish = (tx, rec, pub) -> {
                pub.publishClr(tx, rec);
                clrCount.incrementAndGet();
                throw new IOException("Simulated in-memory failure after CLR publication");
            };
            TransactionManager tm = new TransactionManager(lm, postClrLocks, 1L, failAfterPublish);
            Transaction tx = tm.begin(true);
            LockResource res = LockResource.table(1);
            tm.acquireExclusiveLock(tx, res);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            assertThrows(IOException.class, () -> tm.rollback(tx));
            assertEquals(1, clrCount.get());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertEquals(Set.of(res), postClrLocks.getHeldResources(tx.getId()));
            assertTrue(lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .anyMatch(r -> r.type() == LogRecordType.CLR));
        }
    }

    @Test
    void clrPublisherContractEnforcesSinglePublicationAndMatchingLsn() throws IOException {
        LockResource t1 = LockResource.table(1);

        // 1. Handler returns current lastLSN without calling ClrPublisher
        LockManager lmZero = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("clr_zero_calls.wal"))) {
            UndoRecordHandler noPublishHandler = (tx, rec, pub) -> tx.getLastLSN();
            TransactionManager tm = new TransactionManager(lm, lmZero, 1L, noPublishHandler);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lmZero.getHeldResources(tx.getId()));
            List<LogRecordType> types = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .map(LogRecord::type).toList();
            assertEquals(List.of(LogRecordType.BEGIN, LogRecordType.PAGE_WRITE, LogRecordType.ABORT), types);
        }

        // 2. Handler invokes ClrPublisher twice (even swallowing 2nd exception and returning 1st CLR LSN)
        LockManager lmDouble = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("clr_double_call.wal"))) {
            AtomicInteger calls = new AtomicInteger(0);
            UndoRecordHandler doublePublishHandler = (tx, rec, pub) -> {
                long firstClr = pub.publishClr(tx, rec);
                calls.incrementAndGet();
                try {
                    pub.publishClr(tx, rec);
                } catch (IllegalStateException expected) {
                    calls.incrementAndGet();
                }
                return firstClr;
            };
            TransactionManager tm = new TransactionManager(lm, lmDouble, 1L, doublePublishHandler);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertEquals(2, calls.get());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lmDouble.getHeldResources(tx.getId()));
            long clrRecords = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream()
                    .filter(r -> r.type() == LogRecordType.CLR).count();
            assertEquals(1L, clrRecords);
        }

        // 3. Handler publishes once cleanly but returns wrong LSN
        LockManager lmWrongLsn = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("clr_wrong_lsn.wal"))) {
            UndoRecordHandler wrongReturnHandler = (tx, rec, pub) -> {
                pub.publishClr(tx, rec);
                return rec.lsn();
            };
            TransactionManager tm = new TransactionManager(lm, lmWrongLsn, 1L, wrongReturnHandler);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lmWrongLsn.getHeldResources(tx.getId()));
        }
    }

    @Test
    void rollbackPreflightRejectsUnexpectedLifecycleRecordsBeforeWalWrites() throws IOException {
        LockResource t1 = LockResource.table(1);

        // 1. Full rollback with COMMIT injected into active chain fails in preflight before ABORT is appended
        LockManager lockCommit = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("preflight_unexpected_commit.wal"))) {
            AtomicBoolean undoInvoked = new AtomicBoolean(false);
            TransactionManager tm = new TransactionManager(lm, lockCommit, 1L, (tx, rec, pub) -> {
                undoInvoked.set(true);
                return pub.publishClr(tx, rec);
            });
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            long badCommitLsn = lm.appendCommit(tx.getId().value(), tx.getBeginLSN());
            tx.setLastLSN(badCommitLsn);
            tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});

            long preNextLsn = lm.getNextLSN();
            long preTailPos = lm.getCleanTailFilePos();

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertFalse(undoInvoked.get());
            assertEquals(preNextLsn, lm.getNextLSN());
            assertEquals(preTailPos, lm.getCleanTailFilePos());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lockCommit.getHeldResources(tx.getId()));
        }

        // 2. Full rollback with unexpected TX_END record fails before rollback WAL writes
        LockManager lockTxEnd = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("preflight_unexpected_txend.wal"))) {
            AtomicBoolean undoInvoked = new AtomicBoolean(false);
            TransactionManager tm = new TransactionManager(lm, lockTxEnd, 1L, (tx, rec, pub) -> {
                undoInvoked.set(true);
                return pub.publishClr(tx, rec);
            });
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            long badTxEndLsn = lm.appendTxEnd(tx.getId().value(), tx.getBeginLSN());
            tx.setLastLSN(badTxEndLsn);

            long preNextLsn = lm.getNextLSN();
            long preTailPos = lm.getCleanTailFilePos();

            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertFalse(undoInvoked.get());
            assertEquals(preNextLsn, lm.getNextLSN());
            assertEquals(preTailPos, lm.getCleanTailFilePos());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lockTxEnd.getHeldResources(tx.getId()));
        }

        // 3. rollbackTo rejects invalid lifecycle record inside undo range before writing any CLR
        LockManager lockSp = new LockManager();
        try (LogManager lm = LogManager.open(tempDir.resolve("preflight_savepoint_unexpected_abort.wal"))) {
            AtomicBoolean undoInvoked = new AtomicBoolean(false);
            TransactionManager tm = new TransactionManager(lm, lockSp, 1L, (tx, rec, pub) -> {
                undoInvoked.set(true);
                return pub.publishClr(tx, rec);
            });
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            long savepointLsn = tm.logPageWrite(tx, 0, 0, new byte[]{1}, new byte[]{2});
            long badAbortLsn = lm.appendAbort(tx.getId().value(), savepointLsn);
            tx.setLastLSN(badAbortLsn);
            tm.logPageWrite(tx, 0, 8, new byte[]{3}, new byte[]{4});

            long preNextLsn = lm.getNextLSN();
            long preTailPos = lm.getCleanTailFilePos();

            assertThrows(IllegalStateException.class, () -> tm.rollbackTo(tx, savepointLsn));
            assertFalse(undoInvoked.get());
            assertEquals(preNextLsn, lm.getNextLSN());
            assertEquals(preTailPos, lm.getCleanTailFilePos());
            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(tm.isFailStop());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());
            assertEquals(Set.of(t1), lockSp.getHeldResources(tx.getId()));
        }
    }

    @Test
    void uncertainPageWriteAppendFailureMovesTransactionToInDoubtAndFailStops() throws IOException {
        LockResource t1 = LockResource.table(1);
        FaultyWalOps ops = new FaultyWalOps();
        LockManager lockMgr = new LockManager();

        try (LogManager lm = LogManager.open(tempDir.resolve("uncertain_page_write.wal"), ops)) {
            TransactionManager tm = new TransactionManager(lm, lockMgr);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            long expectedLastLsn = tx.getBeginLSN();

            // Cleanly repaired partial write leaves transaction ACTIVE and usable.
            ops.failWriteWhenType = LogRecordType.PAGE_WRITE;
            assertThrows(IOException.class, () -> tm.logPageWrite(tx, 1, 0, new byte[]{1}, new byte[]{2}));
            assertFalse(lm.isUnusable());
            assertFalse(tm.isFailStop());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(expectedLastLsn, tx.getLastLSN());
            assertSame(tx, tm.currentTransaction().orElseThrow());

            // Unclean partial write (truncate fails) makes outcome uncertain -> IN_DOUBT + fail-stop.
            ops.failWriteWhenType = LogRecordType.PAGE_WRITE;
            ops.failTruncate = true;
            assertThrows(IOException.class, () -> tm.logPageWrite(tx, 1, 0, new byte[]{1}, new byte[]{2}));

            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertEquals(expectedLastLsn, tx.getLastLSN());
            assertTrue(tm.isFailStop());
            assertTrue(lm.isUnusable());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertEquals(Set.of(t1), lockMgr.getHeldResources(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());

            assertThrows(IllegalStateException.class, () -> tm.begin(true));
            assertThrows(IllegalStateException.class, tm::requireActiveTransaction);
            assertThrows(IllegalStateException.class, () -> tm.commit(tx));
            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertThrows(IllegalStateException.class, () -> tm.acquireSharedLock(tx, t1));
            assertThrows(IllegalStateException.class, () -> tm.logPageWrite(tx, 1, 0, new byte[]{1}, new byte[]{2}));
        }
    }

    @Test
    void uncertainPageAllocateAppendFailureMovesTransactionToInDoubtAndFailStops() throws IOException {
        LockResource t1 = LockResource.table(1);
        FaultyWalOps ops = new FaultyWalOps();
        LockManager lockMgr = new LockManager();

        try (LogManager lm = LogManager.open(tempDir.resolve("uncertain_page_allocate.wal"), ops)) {
            TransactionManager tm = new TransactionManager(lm, lockMgr);
            Transaction tx = tm.begin(true);
            tm.acquireExclusiveLock(tx, t1);
            long expectedLastLsn = tx.getBeginLSN();

            // Cleanly repaired partial write leaves transaction ACTIVE and usable.
            ops.failWriteWhenType = LogRecordType.PAGE_ALLOCATE;
            assertThrows(IOException.class, () -> tm.logPageAllocate(tx, 2, 2));
            assertFalse(lm.isUnusable());
            assertFalse(tm.isFailStop());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(expectedLastLsn, tx.getLastLSN());
            assertSame(tx, tm.currentTransaction().orElseThrow());

            // Unclean partial write (truncate fails) makes outcome uncertain -> IN_DOUBT + fail-stop.
            ops.failWriteWhenType = LogRecordType.PAGE_ALLOCATE;
            ops.failTruncate = true;
            assertThrows(IOException.class, () -> tm.logPageAllocate(tx, 2, 2));

            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertEquals(expectedLastLsn, tx.getLastLSN());
            assertTrue(tm.isFailStop());
            assertTrue(lm.isUnusable());
            assertTrue(tm.isTransactionRegistered(tx.getId()));
            assertEquals(Set.of(t1), lockMgr.getHeldResources(tx.getId()));
            assertTrue(tm.currentTransaction().isEmpty());

            assertThrows(IllegalStateException.class, () -> tm.begin(true));
            assertThrows(IllegalStateException.class, tm::requireActiveTransaction);
            assertThrows(IllegalStateException.class, () -> tm.commit(tx));
            assertThrows(IllegalStateException.class, () -> tm.rollback(tx));
            assertThrows(IllegalStateException.class, () -> tm.acquireSharedLock(tx, t1));
            assertThrows(IllegalStateException.class, () -> tm.logPageAllocate(tx, 2, 2));
        }
    }

    private static UndoRecordHandler recordingHandler(List<LogRecord> recorded) {
        return (tx, rec, clrPublisher) -> {
            recorded.add(rec);
            return clrPublisher.publishClr(tx, rec);
        };
    }

    private static final class FaultyWalOps implements LogManager.WalFileOps {
        volatile LogRecordType failWriteWhenType = null;
        volatile boolean failTruncate = false;
        volatile boolean failNextForce = false;
        volatile boolean failNextRead = false;
        final AtomicInteger forceCount = new AtomicInteger(0);

        @Override
        public LogManager.WalChannel openChannel(Path path, boolean createNew) throws IOException {
            FileChannel fc = createNew
                    ? FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)
                    : FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            return new LogManager.WalChannel() {
                @Override
                public long size() throws IOException {
                    return fc.size();
                }

                @Override
                public int read(ByteBuffer dst, long position) throws IOException {
                    if (failNextRead) {
                        failNextRead = false;
                        throw new IOException("Simulated preflight WAL read failure");
                    }
                    return fc.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    LogRecordType failType = failWriteWhenType;
                    if (failType != null && position >= LogSequenceNumber.WAL_HEADER_REGION_SIZE
                            && src.remaining() >= LogRecord.RECORD_HEADER_SIZE) {
                        int typeOffset = src.position() + 28;
                        if (src.get(typeOffset) == failType.getCode()) {
                            failWriteWhenType = null;
                            byte[] partial = new byte[12];
                            src.get(partial);
                            fc.write(ByteBuffer.wrap(partial), position);
                            throw new IOException("Simulated append failure for " + failType);
                        }
                    }
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    if (failTruncate) {
                        throw new IOException("Simulated WAL truncate failure");
                    }
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    if (failNextForce) {
                        failNextForce = false;
                        throw new IOException("Simulated WAL force failure");
                    }
                    forceCount.incrementAndGet();
                    fc.force(metaData);
                }

                @Override
                public void close() throws IOException {
                    fc.close();
                }
            };
        }

        @Override
        public void atomicMove(Path source, Path target, boolean replaceExisting) throws IOException {
            if (replaceExisting) {
                FilesMoveHelper.moveAtomicReplace(source, target);
            } else {
                java.nio.file.Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        }

        @Override
        public void syncDirectory(Path directory) {
        }

        private static final class FilesMoveHelper {
            static void moveAtomicReplace(Path src, Path dst) throws IOException {
                java.nio.file.Files.move(src, dst, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }
}
