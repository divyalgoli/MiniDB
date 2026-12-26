package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalAnalyzerTest {

    @TempDir
    Path tempDir;

    @Test
    void emptyWalProducesInitialNextTxnIdAndZeroWork() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("empty.wal"))) {
            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(log, 0);
            assertEquals(LogSequenceNumber.INITIAL_LSN, analysis.firstLSN());
            assertEquals(LogSequenceNumber.INITIAL_LSN, analysis.preRecoveryNextLSN());
            assertEquals(LogSequenceNumber.INITIAL_LSN, analysis.redoStartLSN());
            assertEquals(0L, analysis.maxSeenTxnId());
            assertEquals(1L, analysis.nextTxnId());
            assertEquals(0, analysis.totalRecordsScanned());
            assertTrue(analysis.winnersWithoutTxEnd().isEmpty());
            assertTrue(analysis.losers().isEmpty());

            RecoveryResult summary = analysis.toAnalysisResult();
            assertEquals(1L, summary.nextTxnId());
            assertEquals(0, summary.committedTransactions());
            assertEquals(0, summary.rolledBackTransactions());
        }
    }

    @Test
    void interleavedTransactionsAndPartialStatesAreClassifiedAccurately() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("interleaved.wal"))) {
            // T1: ended cleanly after COMMIT
            long t1Begin = log.appendBegin(1L);
            long t1Write = log.appendPageWrite(1L, t1Begin, 0, 0, bytes(1, 2), bytes(3, 4));
            long t1Commit = log.appendCommit(1L, t1Write);
            log.appendTxEnd(1L, t1Commit);

            // T2: COMMIT without TX_END (winner needing TX_END)
            long t2Begin = log.appendBegin(2L);
            long t2Write = log.appendPageWrite(2L, t2Begin, 0, 1, bytes(5), bytes(6));
            long t2Commit = log.appendCommit(2L, t2Write);

            // T3: ABORT with partial undo (PW2 compensated, PW1 still remaining)
            long t3Begin = log.appendBegin(3L);
            long t3Pw1 = log.appendPageWrite(3L, t3Begin, 0, 10, bytes(10), bytes(11));
            long t3Pw2 = log.appendPageWrite(3L, t3Pw1, 0, 20, bytes(20), bytes(21));
            long t3Abort = log.appendAbort(3L, t3Pw2);
            long t3Clr2 = log.appendClrPageWrite(3L, t3Abort, t3Pw1, 0, 20, bytes(20));

            // T4: fully aborted & ended cleanly (ALLOC + WRITE compensated by two CLRs)
            long t4Begin = log.appendBegin(4L);
            long t4Alloc = log.appendPageAllocate(4L, t4Begin, 1, 1);
            long t4Pw = log.appendPageWrite(4L, t4Alloc, 1, 0, bytes(0, 0), bytes(7, 8));
            long t4Abort = log.appendAbort(4L, t4Pw);
            long t4ClrPw = log.appendClrPageWrite(4L, t4Abort, t4Alloc, 1, 0, bytes(0, 0));
            long t4ClrAlloc = log.appendClrPageAllocate(4L, t4ClrPw, t4Begin);
            log.appendTxEnd(4L, t4ClrAlloc);

            // T5: still ACTIVE
            long t5Begin = log.appendBegin(5L);
            long t5Pw = log.appendPageWrite(5L, t5Begin, 1, 4, bytes(0), bytes(9));

            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(log, 1);
            assertEquals(LogSequenceNumber.INITIAL_LSN, analysis.redoStartLSN());
            assertEquals(5L, analysis.maxSeenTxnId());
            assertEquals(6L, analysis.nextTxnId());
            assertEquals(21, analysis.totalRecordsScanned());
            assertEquals(2, analysis.endedTransactionCount());
            assertEquals(2, analysis.committedTransactionCount()); // T1 + T2

            assertEquals(List.of(new WalAnalyzer.WinnerWithoutTxEnd(2L, t2Commit)),
                    analysis.winnersWithoutTxEnd());
            assertEquals(List.of(
                    new WalAnalyzer.TxUndoTarget(5L, t5Begin, t5Pw, t5Pw, false),
                    new WalAnalyzer.TxUndoTarget(3L, t3Begin, t3Clr2, t3Pw1, true)
            ), analysis.losers());
            assertTrue(analysis.hasLoggedAllocations());
            assertEquals(1, analysis.firstTrackedAllocPageId());
            assertEquals(2L, analysis.expectedNextAllocPageId());
        }
    }

    @Test
    void repeatedRollbackToChainsValidateWhilePreservingActiveProgression() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("multi_savepoint.wal"))) {
            long b = log.appendBegin(10L);
            long w1 = log.appendPageWrite(10L, b, 0, 0, bytes(1), bytes(2));
            long w2 = log.appendPageWrite(10L, w1, 0, 4, bytes(3), bytes(4));
            // Savepoint 1 rollback of w2 -> CLR sets undoNextLSN = w1
            long clrW2 = log.appendClrPageWrite(10L, w2, w1, 0, 4, bytes(3));
            // Continue statement, then second rollbackTo w1
            long w3 = log.appendPageWrite(10L, clrW2, 0, 8, bytes(5), bytes(6));
            long clrW3 = log.appendClrPageWrite(10L, w3, clrW2, 0, 8, bytes(5));
            // Final statement + ABORT + complete full rollback through w1 -> b
            long w4 = log.appendPageWrite(10L, clrW3, 0, 12, bytes(7), bytes(8));
            long abort = log.appendAbort(10L, w4);
            long clrW4 = log.appendClrPageWrite(10L, abort, clrW3, 0, 12, bytes(7));
            long clrW1 = log.appendClrPageWrite(10L, clrW4, b, 0, 0, bytes(1));
            log.appendTxEnd(10L, clrW1);

            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(log, 1);
            assertTrue(analysis.losers().isEmpty());
            assertTrue(analysis.winnersWithoutTxEnd().isEmpty());
            assertEquals(1, analysis.endedTransactionCount());
            assertEquals(0, analysis.committedTransactionCount());
        }
    }

    @Test
    void rejectsLifecycleAndPrevLsnViolations() throws IOException {
        // 1. Invalid prevLSN (skips predecessor inside same txn)
        assertAnalyzeFails("bad_prev.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            log.appendPageWrite(1L, b, 0, 4, bytes(3), bytes(4));
            assertTrue(w1 > b);
        }, "Invalid prevLSN");

        // 2. Duplicate BEGIN (active and after TX_END)
        assertAnalyzeFails("dup_begin_active.wal", 1, log -> {
            log.appendBegin(1L);
            log.appendBegin(1L);
        }, "Duplicate BEGIN");

        assertAnalyzeFails("dup_begin_ended.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long c = log.appendCommit(1L, b);
            log.appendTxEnd(1L, c);
            log.appendBegin(1L);
        }, "Duplicate BEGIN");

        // 3. Mutation after COMMIT, after ABORT, and after TX_END
        assertAnalyzeFails("write_after_commit.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long c = log.appendCommit(1L, b);
            log.appendPageWrite(1L, c, 0, 0, bytes(1), bytes(2));
        }, "COMMITTED");

        assertAnalyzeFails("write_after_abort.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w);
            log.appendPageWrite(1L, a, 0, 4, bytes(3), bytes(4));
        }, "ABORTING");

        assertAnalyzeFails("record_after_txend.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long c = log.appendCommit(1L, b);
            long e = log.appendTxEnd(1L, c);
            log.appendCommit(1L, e);
        }, "ENDED");

        // 4. TX_END straight from ACTIVE or before undo completes
        assertAnalyzeFails("txend_active.wal", 1, log -> {
            long b = log.appendBegin(1L);
            log.appendTxEnd(1L, b);
        }, "ACTIVE");

        assertAnalyzeFails("txend_incomplete_undo.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w);
            log.appendTxEnd(1L, a);
        }, "before undo reached BEGIN");
    }

    @Test
    void rejectsClrAncestryTargetAndPayloadMismatches() throws IOException {
        // 1. Cross-transaction undoNextLSN
        assertAnalyzeFails("clr_cross_txn.wal", 1, log -> {
            long b1 = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b1, 0, 0, bytes(1), bytes(2));
            long b2 = log.appendBegin(2L);
            long w2 = log.appendPageWrite(2L, b2, 0, 8, bytes(3), bytes(4));
            log.appendClrPageWrite(2L, w2, w1, 0, 8, bytes(3));
        }, "undoNextLSN");

        // 2. Non-ancestor / skipped PAGE_WRITE (undoNextLSN jumps over w1 to begin)
        assertAnalyzeFails("clr_skips_write.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long w2 = log.appendPageWrite(1L, w1, 0, 4, bytes(3), bytes(4));
            long a = log.appendAbort(1L, w2);
            log.appendClrPageWrite(1L, a, b, 0, 4, bytes(3));
        }, "expected compensated target's prevLSN");

        // 3. Extra CLR when nothing compensatable remains (points to BEGIN)
        assertAnalyzeFails("clr_at_begin.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w1);
            long clr1 = log.appendClrPageWrite(1L, a, b, 0, 0, bytes(1));
            log.appendClrPageWrite(1L, clr1, b, 0, 0, bytes(1));
        }, "no compensatable target");

        // 4. Wrong pageId / wrong offset / wrong before-image bytes / allocation CLR mismatch
        assertAnalyzeFails("clr_wrong_page.wal", 2, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w1);
            log.appendClrPageWrite(1L, a, b, 1, 0, bytes(1));
        }, "pageId");

        assertAnalyzeFails("clr_wrong_offset.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 4, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w1);
            log.appendClrPageWrite(1L, a, b, 0, 8, bytes(1));
        }, "offset");

        assertAnalyzeFails("clr_wrong_bytes.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1, 2), bytes(3, 4));
            long a = log.appendAbort(1L, w1);
            log.appendClrPageWrite(1L, a, b, 0, 0, bytes(1, 99));
        }, "beforeImage");

        assertAnalyzeFails("clr_alloc_for_write.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b, 0, 0, bytes(1), bytes(2));
            long a = log.appendAbort(1L, w1);
            log.appendClrPageAllocate(1L, a, b);
        }, "pageId");

        assertAnalyzeFails("clr_write_for_alloc.wal", 1, log -> {
            long b = log.appendBegin(1L);
            long alloc = log.appendPageAllocate(1L, b, 1, 1);
            long a = log.appendAbort(1L, alloc);
            log.appendClrPageWrite(1L, a, b, 1, 0, bytes(0));
        }, "empty page image");
    }

    @Test
    void rejectsAllocationBoundaryOrderAndMissingBootstrapViolations() throws IOException {
        // 1. Missing bootstrap page before first tracked PAGE_ALLOCATE (initialDiskPageCount=1 < prevPageCount=2)
        assertAnalyzeFails("missing_bootstrap.wal", 1, log -> {
            long b = log.appendBegin(1L);
            log.appendPageAllocate(1L, b, 2, 2);
        }, "Missing pre-allocation bootstrap pages");

        // 2. Duplicate PAGE_ALLOCATE (page 1 allocated twice)
        assertAnalyzeFails("dup_alloc.wal", 1, log -> {
            long b1 = log.appendBegin(1L);
            log.appendCommit(1L, log.appendPageAllocate(1L, b1, 1, 1));
            long b2 = log.appendBegin(2L);
            log.appendPageAllocate(2L, b2, 1, 1);
        }, "Duplicate or out-of-order PAGE_ALLOCATE");

        // 3. Out-of-order backward PAGE_ALLOCATE (allocates 2 then 1)
        assertAnalyzeFails("backward_alloc.wal", 2, log -> {
            long b1 = log.appendBegin(1L);
            long a1 = log.appendPageAllocate(1L, b1, 2, 2);
            log.appendPageAllocate(1L, a1, 1, 1);
        }, "Duplicate or out-of-order PAGE_ALLOCATE");

        // 4. Missing PAGE_ALLOCATE gap (allocates 1 then 3, skipping 2)
        assertAnalyzeFails("gap_alloc.wal", 1, log -> {
            long b1 = log.appendBegin(1L);
            long a1 = log.appendPageAllocate(1L, b1, 1, 1);
            log.appendPageAllocate(1L, a1, 3, 3);
        }, "Missing PAGE_ALLOCATE gap");

        // 5. PAGE_WRITE to page not backed by disk bootstrap and no PAGE_ALLOCATE
        assertAnalyzeFails("write_missing_page.wal", 1, log -> {
            long b = log.appendBegin(1L);
            log.appendPageWrite(1L, b, 1, 0, bytes(1), bytes(2));
        }, "without a preceding PAGE_ALLOCATE");

        // 6. PAGE_WRITE to pageId before its PAGE_ALLOCATE record in WAL (even if diskCount already >= pageId+1)
        assertAnalyzeFails("write_before_alloc.wal", 3, log -> {
            long b1 = log.appendBegin(1L);
            log.appendCommit(1L, log.appendPageWrite(1L, b1, 2, 0, bytes(1), bytes(2)));
            long b2 = log.appendBegin(2L);
            log.appendPageAllocate(2L, b2, 2, 2);
        }, "precedes first tracked PAGE_ALLOCATE");

        // 7. Malformed raw PAGE_ALLOCATE record with pageId != prevPageCount fails header/decode validation
        Path walPath = tempDir.resolve("bad_alloc_record.wal");
        long prev;
        long badLsn;
        try (LogManager log = LogManager.open(walPath)) {
            prev = log.appendBegin(1L);
            badLsn = log.getNextLSN();
        }
        byte[] rawValid = LogRecord.pageAllocate(badLsn, prev, 1L, 1, 1).encode();
        ByteBuffer patch = ByteBuffer.wrap(rawValid).order(ByteOrder.LITTLE_ENDIAN);
        patch.putInt(32, 2); // header pageId=2 != payload prevPageCount=1
        int trailerOffset = rawValid.length - LogRecord.RECORD_TRAILER_SIZE;
        CRC32 crc = new CRC32();
        crc.update(rawValid, 0, trailerOffset);
        patch.putInt(trailerOffset, (int) crc.getValue());
        try (FileChannel fc = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
            fc.write(ByteBuffer.wrap(rawValid), badLsn);
        }
        assertThrows(IOException.class, () -> LogManager.open(walPath));
    }

    @Test
    void validatesCheckpointSnapshotsRejectsCompactedHistoryAndEnforcesTxnIdBounds() throws IOException {
        // 1. Valid CHECKPOINT_END in WAL header sets redoStartLSN = checkpoint.redoLSN()
        Path ckptWal = tempDir.resolve("ckpt_valid.wal");
        try (LogManager log = LogManager.open(ckptWal)) {
            long b1 = log.appendBegin(1L);
            long w1 = log.appendPageWrite(1L, b1, 0, 0, bytes(1), bytes(2));
            long ckpt = log.appendCheckpointEnd(List.of(new LogRecord.ActiveTxnEntry(1L, w1)));
            log.updateHeader(LogSequenceNumber.INITIAL_LSN, ckpt);
            long w2 = log.appendPageWrite(1L, w1, 0, 4, bytes(3), bytes(4));

            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(log, 1);
            assertEquals(ckpt + LogRecord.checkpointEndTotalLength(1), analysis.redoStartLSN());
            assertEquals(List.of(new WalAnalyzer.TxUndoTarget(1L, b1, w2, w2, false)), analysis.losers());
        }

        // 2. CHECKPOINT_END snapshot omitting active txn is rejected
        assertAnalyzeFails("ckpt_mismatch.wal", 1, log -> {
            long b1 = log.appendBegin(1L);
            log.appendPageWrite(1L, b1, 0, 0, bytes(1), bytes(2));
            long ckpt = log.appendCheckpointEnd(List.of());
            log.updateHeader(LogSequenceNumber.INITIAL_LSN, ckpt);
        }, "omits active txnId=1");

        // 3. Compacted WAL (firstLSN > INITIAL_LSN) rejected in Stage 4
        Path compactedWal = tempDir.resolve("compacted.wal");
        try (LogManager log = LogManager.open(compactedWal)) {
            long b = log.appendBegin(1L);
            long nextAfterBegin = log.getNextLSN();
            log.updateHeader(nextAfterBegin, 0L);
        }
        // Rewrite file body starting at firstLSN = nextAfterBegin cleanly via fresh header slot
        try (FileChannel fc = FileChannel.open(compactedWal, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            fc.truncate(LogSequenceNumber.WAL_HEADER_REGION_SIZE);
        }
        try (LogManager reopened = LogManager.open(compactedWal)) {
            IOException ex = assertThrows(IOException.class, () -> WalAnalyzer.analyze(reopened, 0));
            assertTrue(ex.getMessage().contains("Compacted WAL history"));
        }

        // 4. TxnId boundary tests: Long.MAX_VALUE - 2, Long.MAX_VALUE - 1, and Long.MAX_VALUE rejection
        try (LogManager maxMinusTwoWal = LogManager.open(tempDir.resolve("txn_max_minus_2.wal"))) {
            long id = Long.MAX_VALUE - 2L;
            long b = maxMinusTwoWal.appendBegin(id);
            maxMinusTwoWal.appendCommit(id, b);
            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(maxMinusTwoWal, 0);
            assertEquals(id, analysis.maxSeenTxnId());
            assertEquals(Long.MAX_VALUE - 1L, analysis.nextTxnId());

            Path dbFile = tempDir.resolve("txn_max_minus_2.db");
            try (DiskManager dm = new DiskManager(dbFile);
                 BufferPoolManager bpm = new BufferPoolManager(2, dm, maxMinusTwoWal)) {
                TxRuntime runtime = TxRuntime.create(maxMinusTwoWal, new LockManager(), bpm, analysis.nextTxnId());
                Transaction lastTx = runtime.manager().begin(true);
                assertEquals(Long.MAX_VALUE - 1L, lastTx.getId().value());
                runtime.manager().commit(lastTx);
                assertThrows(IllegalStateException.class, () -> runtime.manager().begin(true));
            }
        }

        try (LogManager maxMinusOneWal = LogManager.open(tempDir.resolve("txn_max_minus_1.wal"))) {
            long id = Long.MAX_VALUE - 1L;
            long b = maxMinusOneWal.appendBegin(id);
            maxMinusOneWal.appendCommit(id, b);
            WalAnalyzer.Analysis analysis = WalAnalyzer.analyze(maxMinusOneWal, 0);
            assertEquals(id, analysis.maxSeenTxnId());
            assertEquals(Long.MAX_VALUE, analysis.nextTxnId());

            Path dbFile = tempDir.resolve("txn_max_minus_1.db");
            try (DiskManager dm = new DiskManager(dbFile);
                 BufferPoolManager bpm = new BufferPoolManager(2, dm, maxMinusOneWal)) {
                TxRuntime runtime = TxRuntime.create(maxMinusOneWal, new LockManager(), bpm, analysis.nextTxnId());
                IllegalStateException exhausted = assertThrows(
                        IllegalStateException.class,
                        () -> runtime.manager().begin(true)
                );
                assertTrue(exhausted.getMessage().contains("exhausted"));
            }
        }

        try (LogManager maxWal = LogManager.open(tempDir.resolve("txn_max_rejected.wal"))) {
            long id = Long.MAX_VALUE;
            long b = maxWal.appendBegin(id);
            maxWal.appendCommit(id, b);
            IllegalStateException ex = assertThrows(
                    IllegalStateException.class,
                    () -> WalAnalyzer.analyze(maxWal, 0)
            );
            assertTrue(ex.getMessage().contains("exhausted"));
        }
    }

    @Test
    void physicalUndoHelperWorksWithoutBoundThreadTransactionAndRejectsUnsupportedRecords() throws IOException {
        Path dbPath = tempDir.resolve("undo_helper.db");
        Path walPath = tempDir.resolve("undo_helper.wal");
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager log = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, log)) {
            int pId;
            Page p = bpm.newPage();
            pId = p.getPageId();
            bpm.unpinPage(pId, false);

            long txnId = 42L;
            long begin = log.appendBegin(txnId);
            long pw = log.appendPageWrite(txnId, begin, pId, 16, bytes(0, 0, 0), bytes(9, 8, 7));

            // Simulate page already holding the after-image at rec.lsn() (as after Redo)
            Page pinned = bpm.fetchPage(pId);
            pinned.lockWrite();
            byte[] afterImg = new byte[Constants.PAGE_SIZE];
            afterImg[16] = 9;
            afterImg[17] = 8;
            afterImg[18] = 7;
            pinned.installImage(afterImg, pw);
            pinned.unlockWrite();
            bpm.unpinPage(pId, false);

            LogRecord pwRec = log.readRecord(pw);
            long abort = log.appendAbort(txnId, pw);
            PhysicalUndoHandler handler = new PhysicalUndoHandler(bpm, log);

            // Works directly with explicit callback and NO Transaction bound on thread
            long clrLsn = handler.undoPageWrite(pwRec, () ->
                    log.appendClrPageWrite(txnId, abort, pwRec.prevLSN(), pwRec.pageId(), pwRec.offset(), pwRec.beforeImage())
            );
            LogRecord clrRec = log.readRecord(clrLsn);
            assertEquals(pwRec.prevLSN(), clrRec.undoNextLSN());
            assertArrayEquals(bytes(0, 0, 0), clrRec.afterImage());

            Page verify = bpm.fetchPage(pId);
            verify.lockRead();
            assertEquals(0, verify.getData()[16]);
            assertEquals(0, verify.getData()[17]);
            assertEquals(0, verify.getData()[18]);
            assertEquals(clrLsn, verify.getPageLSN());
            assertTrue(verify.isDirty());
            verify.unlockRead();
            bpm.unpinPage(pId, false);

            // Still rejects PAGE_ALLOCATE
            long allocLsn = log.appendPageAllocate(99L, log.appendBegin(99L), 1, 1);
            LogRecord allocRec = log.readRecord(allocLsn);
            assertThrows(IllegalStateException.class, () -> handler.undoPageWrite(allocRec, () -> 0L));
        }
    }

    @FunctionalInterface
    private interface WalPopulator {
        void populate(LogManager log) throws IOException;
    }

    private void assertAnalyzeFails(String fileName, int initialPageCount, WalPopulator populator, String expectedMsg)
            throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve(fileName))) {
            populator.populate(log);
            IOException ex = assertThrows(IOException.class, () -> WalAnalyzer.analyze(log, initialPageCount));
            assertTrue(ex.getMessage().contains(expectedMsg),
                    "Expected '" + expectedMsg + "' in: " + ex.getMessage());
        }
    }

    private static byte[] bytes(int... values) {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return result;
    }
}
