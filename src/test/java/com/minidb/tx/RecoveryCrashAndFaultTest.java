package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryCrashAndFaultTest {

    @TempDir
    Path tempDir;

    @Test
    void partialRedoFlushRestartAndPoolSizeOneEvictionConvergeDeterministically() throws IOException {
        Path dbPath = tempDir.resolve("partial_redo.db");
        Path walPath = tempDir.resolve("partial_redo.wal");

        try (DiskManager dm = new DiskManager(dbPath)) {
            for (int i = 0; i < 4; i++) {
                assertEquals(i, dm.allocatePage());
            }
            dm.flush();
        }
        try (LogManager lm = LogManager.open(walPath)) {
            long b = lm.appendBegin(1L);
            long w0 = lm.appendPageWrite(1L, b, 0, 0, new byte[]{0}, new byte[]{1});
            long w1 = lm.appendPageWrite(1L, w0, 1, 0, new byte[]{0}, new byte[]{2});
            long w2 = lm.appendPageWrite(1L, w1, 2, 0, new byte[]{0}, new byte[]{3});
            long w3 = lm.appendPageWrite(1L, w2, 3, 0, new byte[]{0}, new byte[]{4});
            long c = lm.appendCommit(1L, w3);
            lm.appendTxEnd(1L, c);
            lm.flushTo(lm.getNextLSN());
        }

        // First recovery attempt flushes pages 0 and 1 (via eviction on 1-frame pool), then fails writing page 2!
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();
        faults.failWritePagePredicate = pageId -> pageId == 2;
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath)) {
            BufferPoolManager small = StorageTestSupport.newFaultyStrictBufferPool(1, dm, lm, faults);
            assertThrows(IOException.class, () -> RecoveryManager.recover(dm, small, lm));
            // Verify pin and write latch were released: close() throws IOException (not pin IllegalStateException).
            assertThrows(IOException.class, small::close);
            assertPageReleasedAndUnpinned(small, 2);
            faults.reset();
            small.close();
        }

        // Disk already has pages 0 & 1 redone, while pages 2 & 3 are still 0.
        try (DiskManager checkDm = new DiskManager(dbPath)) {
            assertEquals(1, readByte(checkDm, 0, 0));
            assertEquals(2, readByte(checkDm, 1, 0));
            assertEquals(0, readByte(checkDm, 2, 0));
            assertEquals(0, readByte(checkDm, 3, 0));
        }

        // Reopen with fresh 1-frame strict pool and replay retained WAL -> converges cleanly.
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager oneFrame = new BufferPoolManager(1, dm, lm)) {
            RecoveryResult res = RecoveryManager.recover(dm, oneFrame, lm);
            assertEquals(4, res.redoneRecords());
            assertEquals(1, readByte(dm, 0, 0));
            assertEquals(2, readByte(dm, 1, 0));
            assertEquals(3, readByte(dm, 2, 0));
            assertEquals(4, readByte(dm, 3, 0));
        }
    }

    @Test
    void crashDuringUndoVariantsResumeWithoutDuplicateAbortOrClr() throws IOException {
        // Variant A: Crash after ABORT before any CLR
        verifyUndoResume("undo_after_abort", (lm, b, w1, w2) -> lm.appendAbort(1L, w2));

        // Variant B: Crash after ABORT + 1 of 2 CLRs (with restored byte already persisted on page 1)
        verifyUndoResume("undo_after_one_clr", (lm, b, w1, w2) -> {
            long abort = lm.appendAbort(1L, w2);
            lm.appendClrPageWrite(1L, abort, w1, 1, 0, new byte[]{0});
        });

        // Variant C: Crash after CLR appended in WAL BEFORE its byte restoration reached disk
        // (verified because initial .db is zeros, Redo applies w1 + w2 then CLR(w2)!)
        verifyUndoResume("undo_after_clr_before_install", (lm, b, w1, w2) -> {
            long abort = lm.appendAbort(1L, w2);
            long clr2 = lm.appendClrPageWrite(1L, abort, w1, 1, 0, new byte[]{0});
            lm.flushTo(clr2);
        });
    }

    private interface PreCrashUndoWriter {
        void writeUndoPrefix(LogManager lm, long b, long w1, long w2) throws IOException;
    }

    private void verifyUndoResume(String prefix, PreCrashUndoWriter writer) throws IOException {
        Path dbPath = tempDir.resolve(prefix + ".db");
        Path walPath = tempDir.resolve(prefix + ".wal");
        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            assertEquals(1, dm.allocatePage());
            dm.flush();
        }
        try (LogManager lm = LogManager.open(walPath)) {
            long b = lm.appendBegin(1L);
            long w1 = lm.appendPageWrite(1L, b, 0, 0, new byte[]{0}, new byte[]{77});
            long w2 = lm.appendPageWrite(1L, w1, 1, 0, new byte[]{0}, new byte[]{88});
            writer.writeUndoPrefix(lm, b, w1, w2);
            lm.flushTo(lm.getNextLSN());
        }

        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            RecoveryResult res = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(1, res.rolledBackTransactions());
            assertEquals(1, res.txEndRecordsAppended());
            assertEquals(0, readByte(dm, 0, 0));
            assertEquals(0, readByte(dm, 1, 0));

            List<LogRecord> recs = lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN);
            assertEquals(1L, recs.stream().filter(r -> r.type() == LogRecordType.ABORT).count());
            assertEquals(2L, recs.stream().filter(r -> r.type() == LogRecordType.CLR).count());
            assertEquals(1L, recs.stream().filter(r -> r.type() == LogRecordType.TX_END).count());
        }
    }

    @Test
    void tornWalTailAndZeroDbTailRecoverEndToEnd() throws IOException {
        Path dbPath = tempDir.resolve("torn_tails.db");
        Path walPath = tempDir.resolve("torn_tails.wal");

        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }
        long commitEndLsn;
        try (LogManager lm = LogManager.open(walPath)) {
            long b = lm.appendBegin(1L);
            long w = lm.appendPageWrite(1L, b, 0, 10, new byte[]{0, 0}, new byte[]{42, 43});
            long c = lm.appendCommit(1L, w);
            lm.appendTxEnd(1L, c);
            commitEndLsn = lm.getNextLSN();
            lm.flushTo(commitEndLsn);
        }

        // Append torn incomplete WAL record + trailing zero-filled partial page in .db
        byte[] tornClr = LogRecord.clrPageWrite(commitEndLsn, commitEndLsn - 48, 1L, LogSequenceNumber.INITIAL_LSN,
                0, 10, new byte[]{0, 0}).encode();
        try (FileChannel walFc = FileChannel.open(walPath, StandardOpenOption.WRITE);
             FileChannel dbFc = FileChannel.open(dbPath, StandardOpenOption.WRITE)) {
            walFc.write(ByteBuffer.wrap(tornClr, 0, 20), walFc.size());
            dbFc.write(ByteBuffer.allocate(512), dbFc.size());
        }

        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            assertEquals(1, dm.getPageCount());
            assertEquals(commitEndLsn, lm.getNextLSN());
            RecoveryResult res = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(1, res.committedTransactions());
            assertEquals(42, readByte(dm, 0, 10));
            assertEquals(43, readByte(dm, 0, 11));
        }
    }

    @Test
    void preflightRejectsIncompatibleConfigurations() throws IOException {
        Path dbPath = tempDir.resolve("preflight.db");
        Path walPath = tempDir.resolve("preflight.wal");
        Path otherWalPath = tempDir.resolve("other.wal");

        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             LogManager otherLm = LogManager.open(otherWalPath);
             BufferPoolManager strict = new BufferPoolManager(2, dm, lm);
             BufferPoolManager legacy = new BufferPoolManager(2, dm)) {

            assertThrows(NullPointerException.class, () -> RecoveryManager.recover(null, strict, lm));
            assertThrows(NullPointerException.class, () -> RecoveryManager.recover(dm, null, lm));
            assertThrows(NullPointerException.class, () -> RecoveryManager.recover(dm, strict, null));

            assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, legacy, lm));

            BufferPoolManager mismatched = new BufferPoolManager(2, dm, otherLm);
            assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, mismatched, lm));
            mismatched.close();

            // Non-empty pool rejected
            Page alloc = strict.newPage();
            int pId = alloc.getPageId();
            strict.unpinPage(pId, false);
            assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, strict, lm));

            // Bootstrap pool rejected
            try (DiskManager emptyDm = new DiskManager(tempDir.resolve("boot.db"));
                 BufferPoolManager boot = BufferPoolManager.forBootstrap(2, emptyDm, lm)) {
                assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(emptyDm, boot, lm));
            }
        }

        // Closed pool, closed log, and closed disk rejected
        try (DiskManager dm = new DiskManager(tempDir.resolve("closed_checks.db"))) {
            LogManager lm = LogManager.open(tempDir.resolve("closed_checks.wal"));
            BufferPoolManager bpm = new BufferPoolManager(2, dm, lm);
            bpm.close();
            assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, bpm, lm));

            BufferPoolManager bpm2 = new BufferPoolManager(2, dm, lm);
            lm.close();
            assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, bpm2, lm));
            bpm2.close();

            try (LogManager lm2 = LogManager.open(tempDir.resolve("closed_checks.wal"))) {
                BufferPoolManager bpm3 = new BufferPoolManager(2, dm, lm2);
                dm.close();
                assertThrows(IllegalStateException.class, () -> RecoveryManager.recover(dm, bpm3, lm2));
            }
        }
    }

    @Test
    void recoveryFailuresReleasePinsLatchesSidecarLockAndAllowRetry() throws IOException {
        Path dbPath = tempDir.resolve("fault_retry.db");
        Path walPath = tempDir.resolve("fault_retry.wal");

        try (DiskManager dm = new DiskManager(dbPath)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }
        try (LogManager lm = LogManager.open(walPath)) {
            long b = lm.appendBegin(1L);
            long w = lm.appendPageWrite(1L, b, 0, 0, new byte[]{0}, new byte[]{55});
            lm.flushTo(w); // uncommitted loser
        }

        // 1. WAL force failure during final flushTo
        FaultyWalOps walOps = new FaultyWalOps();
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath, walOps)) {
            BufferPoolManager bpm = new BufferPoolManager(2, dm, lm);
            walOps.failNextOperationalForce = true;
            assertThrows(IOException.class, () -> RecoveryManager.recover(dm, bpm, lm));
            assertThrows(IOException.class, bpm::close); // WAL unusable refuses dirty page 0 flush (and proves pinCount==0)
            assertPageReleasedAndUnpinned(bpm, 0);
        }

        // Retry with clean WAL/disk proves <db>.lock was released and previous failed force didn't corrupt state.
        // ABORT+CLR+TX_END reached the OS channel before final flushTo's force() threw and were forced on reopen.
        try (DiskManager dm = new DiskManager(dbPath);
             LogManager lm = LogManager.open(walPath);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            RecoveryResult recovered = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(0, readByte(dm, 0, 0));
            assertEquals(0, recovered.rolledBackTransactions());
            assertEquals(List.of(LogRecordType.BEGIN, LogRecordType.PAGE_WRITE,
                            LogRecordType.ABORT, LogRecordType.CLR, LogRecordType.TX_END),
                    lm.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).stream().map(LogRecord::type).toList());
        }

        // 2. DiskManager/PageStore flush failure during pool.flushAllPages()
        Path diskFailDb = tempDir.resolve("disk_flush_fail.db");
        Path diskFailWal = tempDir.resolve("disk_flush_fail.wal");
        try (DiskManager dm = new DiskManager(diskFailDb)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }
        try (LogManager lm = LogManager.open(diskFailWal)) {
            long b = lm.appendBegin(1L);
            long w = lm.appendPageWrite(1L, b, 0, 0, new byte[]{0}, new byte[]{66});
            long c = lm.appendCommit(1L, w);
            lm.appendTxEnd(1L, c);
            lm.flushTo(lm.getNextLSN());
        }

        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();
        faults.failFlushes = true;
        try (DiskManager dm = new DiskManager(diskFailDb);
             LogManager lm = LogManager.open(diskFailWal)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyStrictBufferPool(2, dm, lm, faults);
            assertThrows(IOException.class, () -> RecoveryManager.recover(dm, bpm, lm));
            assertPageReleasedAndUnpinned(bpm, 0);
            faults.failFlushes = false;
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(diskFailDb);
             LogManager lm = LogManager.open(diskFailWal);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            RecoveryResult retry = RecoveryManager.recover(dm, bpm, lm);
            assertEquals(66, readByte(dm, 0, 0));
            assertEquals(1, retry.redoneRecords());
        }

        // 3. Missing page referenced by PAGE_WRITE fails cleanly and releases sidecar lock
        Path missingDb = tempDir.resolve("missing_page.db");
        Path missingWal = tempDir.resolve("missing_page.wal");
        try (DiskManager dm = new DiskManager(missingDb)) {
            assertEquals(0, dm.allocatePage());
            dm.flush();
        }
        try (LogManager lm = LogManager.open(missingWal)) {
            long b = lm.appendBegin(1L);
            lm.appendPageWrite(1L, b, 5, 0, new byte[]{0}, new byte[]{1});
        }
        try (DiskManager dm = new DiskManager(missingDb);
             LogManager lm = LogManager.open(missingWal);
             BufferPoolManager bpm = new BufferPoolManager(2, dm, lm)) {
            assertThrows(IOException.class, () -> RecoveryManager.recover(dm, bpm, lm));
            assertPageReleasedAndUnpinned(bpm, 0);
        }
        try (DiskManager dm = new DiskManager(missingDb)) {
            assertEquals(1, dm.getPageCount()); // proves <db>.lock was released
        }
    }

    private static void assertPageReleasedAndUnpinned(BufferPoolManager bpm, int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            // Prove no write latch was leaked by acquiring writeLock from another thread deterministically.
            CompletableFuture<Void> otherThreadWriteLock = CompletableFuture.runAsync(() -> {
                page.lockWrite();
                page.unlockWrite();
            });
            try {
                otherThreadWriteLock.get(5, TimeUnit.SECONDS);
            } catch (Exception ex) {
                throw new AssertionError("Page write latch leaked after failed recovery", ex);
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
        // deletePage succeeds only when pinCount == 0.
        assertTrue(bpm.deletePage(pageId), "Page pin leaked after failed recovery");
    }

    private static byte readByte(DiskManager dm, int pageId, int offset) throws IOException {
        byte[] page = new byte[Constants.PAGE_SIZE];
        dm.readPage(pageId, page);
        return page[offset];
    }

    private static final class FaultyWalOps implements LogManager.WalFileOps {
        volatile boolean failNextOperationalForce = false;

        @Override
        public LogManager.WalChannel openChannel(Path path, boolean createNew) throws IOException {
            FileChannel fc = createNew
                    ? FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)
                    : FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            return new LogManager.WalChannel() {
                private int forceCalls = 0;

                @Override
                public long size() throws IOException {
                    return fc.size();
                }

                @Override
                public int read(ByteBuffer dst, long position) throws IOException {
                    return fc.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    forceCalls++;
                    // Skip the initial LogManager.open() force (call 1) and fail on the operational flush.
                    if (forceCalls > 1 && failNextOperationalForce) {
                        failNextOperationalForce = false;
                        throw new IOException("Simulated WAL force failure during recovery");
                    }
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
                java.nio.file.Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } else {
                java.nio.file.Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        }

        @Override
        public void syncDirectory(Path directory) {
        }
    }
}
