package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalManagerAndRecoveryTailTest {

    @TempDir
    Path tempDir;

    @Test
    void rejectsExistingInvalidWalNeverOverwritingAndRespectsOrphanTempRules() throws IOException {
        // 1. Existing 0-byte .wal is corruption, never recreated.
        Path emptyWal = tempDir.resolve("empty.wal");
        Files.write(emptyWal, new byte[0]);
        assertThrows(IOException.class, () -> LogManager.open(emptyWal));
        assertEquals(0L, Files.size(emptyWal));

        // 2. Existing 16-byte invalid .wal is never overwritten.
        Path tinyWal = tempDir.resolve("tiny.wal");
        Files.write(tinyWal, new byte[16]);
        assertThrows(IOException.class, () -> LogManager.open(tinyWal));
        assertEquals(16L, Files.size(tinyWal));

        // 3. Orphaned .wal.compact without .wal refuses creation.
        Path missingWithCompact = tempDir.resolve("missing.wal");
        Files.write(tempDir.resolve("missing.wal.compact"), new byte[64]);
        assertThrows(IOException.class, () -> LogManager.open(missingWithCompact));
        assertFalse(Files.exists(missingWithCompact));

        // 4. Stale .wal.init without .wal is replaced safely on fresh initialization;
        // atomicMove failure preserves clean non-existence without fallback.
        Path atomicFailWal = tempDir.resolve("atomic_fail.wal");
        Files.write(tempDir.resolve("atomic_fail.wal.init"), new byte[32]);
        FaultyWalFileOps failAtomic = new FaultyWalFileOps();
        failAtomic.failAtomicMove = true;
        assertThrows(AtomicMoveNotSupportedException.class, () -> LogManager.open(atomicFailWal, failAtomic));
        assertFalse(Files.exists(atomicFailWal));
        assertFalse(Files.exists(tempDir.resolve("atomic_fail.wal.init")));

        // 5. Valid .wal takes precedence and cleans up leftover .wal.init and .wal.compact.
        Path validWal = tempDir.resolve("valid.wal");
        try (LogManager lm = LogManager.open(validWal)) {
            lm.appendBegin(1L);
        }
        Path staleInit = tempDir.resolve("valid.wal.init");
        Path staleCompact = tempDir.resolve("valid.wal.compact");
        Files.write(staleInit, new byte[16]);
        Files.write(staleCompact, new byte[16]);
        try (LogManager reopened = LogManager.open(validWal)) {
            assertEquals(1, reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).size());
        }
        assertFalse(Files.exists(staleInit));
        assertFalse(Files.exists(staleCompact));
    }

    @Test
    void flushToForcesOnlyWhenNeededAndExactEofOpensCleanly() throws IOException {
        Path walPath = tempDir.resolve("flush_behavior.wal");
        FaultyWalFileOps ops = new FaultyWalFileOps();
        long lsn1;
        long lsn2;
        try (LogManager lm = LogManager.open(walPath, ops)) {
            ops.forceCount.set(0);
            lsn1 = lm.appendBegin(1L);
            assertEquals(LogSequenceNumber.INITIAL_LSN, lm.getFlushedLSN());
            lm.flushTo(lsn1);
            assertEquals(1, ops.forceCount.get());
            assertEquals(lm.getNextLSN(), lm.getFlushedLSN());

            // Flushing already-durable LSN is a fast no-op force.
            lm.flushTo(lsn1);
            assertEquals(1, ops.forceCount.get());

            lsn2 = lm.appendCommit(1L, lsn1);
            lm.flushTo(lsn2);
            assertEquals(2, ops.forceCount.get());
        }

        // Reopen at exact EOF (remaining == 0).
        try (LogManager reopened = LogManager.open(walPath)) {
            assertEquals(lsn2 + 48, reopened.getNextLSN());
            assertEquals(2, reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).size());
        }
    }

    @Test
    void truncatesPlausibleIncompleteHeadersAndPayloadsWhileRejectingCorruptTails() throws IOException {
        // Case A: Plausible incomplete final record (>= 40 header bytes, remaining < totalLength) -> truncated
        Path incompleteFullHdrWal = tempDir.resolve("incomplete_payload.wal");
        long validEnd;
        long commitLsn;
        try (LogManager lm = LogManager.open(incompleteFullHdrWal)) {
            long b = lm.appendBegin(1L);
            commitLsn = lm.appendCommit(1L, b);
            lm.flushTo(commitLsn);
            validEnd = lm.getCleanTailFilePos();
        }
        long nextLsn = validEnd;
        byte[] pwBytes = LogRecord.pageWrite(
                nextLsn, commitLsn, 1L, 0, 10, new byte[64], new byte[64]
        ).encode();
        appendRawTail(incompleteFullHdrWal, java.util.Arrays.copyOf(pwBytes, 60)); // full 40B header + partial payload

        try (LogManager reopened = LogManager.open(incompleteFullHdrWal)) {
            assertEquals(validEnd, reopened.getCleanTailFilePos());
            assertEquals(2, reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).size());
        }
        assertEquals(validEnd, Files.size(incompleteFullHdrWal));

        // Case B: Sub-header trailing bytes (0 < remaining < 40) with plausible totalLength -> truncated
        appendRawTail(incompleteFullHdrWal, java.util.Arrays.copyOf(pwBytes, 12));
        try (LogManager reopened = LogManager.open(incompleteFullHdrWal)) {
            assertEquals(validEnd, reopened.getCleanTailFilePos());
        }

        // Case C: Sub-header 4..39 bytes with invalid totalLength (0, -1, 47, > MAX) -> IOException
        for (int badLen : new int[]{0, -1, 47, LogRecord.MAX_WAL_RECORD_SIZE + 8}) {
            Path p = tempDir.resolve("bad_partial_" + badLen + ".wal");
            Files.copy(incompleteFullHdrWal, p);
            byte[] partial = new byte[12];
            ByteBuffer.wrap(partial).order(ByteOrder.LITTLE_ENDIAN).putInt(0, badLen);
            appendRawTail(p, partial);
            assertThrows(IOException.class, () -> LogManager.open(p));
        }

        // Case D: Full >= 40 byte header with zero totalLength / invalid LSN / impossible length -> IOException
        Path badFullHdr = tempDir.resolve("bad_full_hdr.wal");
        Files.copy(incompleteFullHdrWal, badFullHdr);
        byte[] badLsnHdr = java.util.Arrays.copyOf(pwBytes, LogRecord.RECORD_HEADER_SIZE);
        ByteBuffer.wrap(badLsnHdr).order(ByteOrder.LITTLE_ENDIAN).putLong(4, nextLsn + 16); // invalid expected LSN
        appendRawTail(badFullHdr, badLsnHdr);
        assertThrows(IOException.class, () -> LogManager.open(badFullHdr));

        // Case E: Complete-length record with invalid CRC32 -> IOException, not truncated
        Path badCrc = tempDir.resolve("bad_crc.wal");
        Files.copy(incompleteFullHdrWal, badCrc);
        byte[] corruptCrc = pwBytes.clone();
        corruptCrc[corruptCrc.length - 8] ^= 0x01; // corrupt CRC byte
        appendRawTail(badCrc, corruptCrc);
        long sizeBeforeOpen = Files.size(badCrc);
        assertThrows(IOException.class, () -> LogManager.open(badCrc));
        assertEquals(sizeBeforeOpen, Files.size(badCrc));

        // Case F: Complete-length record with invalid backLength -> IOException
        Path badBackLen = tempDir.resolve("bad_backlen.wal");
        Files.copy(incompleteFullHdrWal, badBackLen);
        byte[] corruptBack = pwBytes.clone();
        ByteBuffer.wrap(corruptBack).order(ByteOrder.LITTLE_ENDIAN).putInt(corruptBack.length - 4, 999);
        appendRawTail(badBackLen, corruptBack);
        assertThrows(IOException.class, () -> LogManager.open(badBackLen));
    }

    @Test
    void partialAppendWriteRepairsTailCleanlyAndFailureToTruncateEntersFailStop() throws IOException {
        Path walPath = tempDir.resolve("partial_append.wal");
        FaultyWalFileOps ops = new FaultyWalFileOps();

        long beginLsn;
        long pwLsn;
        try (LogManager lm = LogManager.open(walPath, ops)) {
            beginLsn = lm.appendBegin(1L);
            long tailBeforeFail = lm.getCleanTailFilePos();

            // Inject partial write (writes 15 bytes then throws IOException) -> LogManager truncates & forces cleanly.
            ops.failNextWriteAfterBytes = 15;
            assertThrows(IOException.class, () ->
                    lm.appendPageWrite(1L, beginLsn, 0, 0, new byte[20], new byte[20]));
            assertFalse(lm.isUnusable());
            assertEquals(tailBeforeFail, lm.getCleanTailFilePos());
            assertEquals(tailBeforeFail, Files.size(walPath));

            // Subsequent valid append succeeds seamlessly at the repaired LSN boundary!
            pwLsn = lm.appendPageWrite(1L, beginLsn, 0, 0, new byte[4], new byte[4]);
            assertEquals(beginLsn + 48, pwLsn);
            lm.flushTo(pwLsn);
        }

        try (LogManager reopened = LogManager.open(walPath)) {
            assertEquals(2, reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN).size());
            assertArrayEquals(new byte[4], reopened.readRecord(pwLsn).afterImage());
        }

        // Now inject BOTH write failure AND truncate failure -> LogManager must enter fail-stop immediately!
        try (LogManager lm = LogManager.open(walPath, ops)) {
            ops.failNextWriteAfterBytes = 12;
            ops.failTruncate = true;

            IOException thrown = assertThrows(IOException.class, () -> lm.appendBegin(2L));
            assertTrue(thrown.getSuppressed().length >= 1);
            assertTrue(lm.isUnusable());

            assertThrows(IllegalStateException.class, () -> lm.appendBegin(3L));
            assertThrows(IllegalStateException.class, () -> lm.readRecord(beginLsn));
            assertThrows(IllegalStateException.class, () -> lm.flushTo(pwLsn));
        }
    }

    @Test
    void rejectsTruncatedHeaderRegionEvenWithValidSlot0WithoutModifyingFile() throws IOException {
        Path fullWal = tempDir.resolve("source_full.wal");
        try (LogManager lm = LogManager.open(fullWal)) {
            lm.appendBegin(1L);
        }

        // Copy only the first 4100 bytes (Slot 0 at 0..39 is valid, but < 8192-byte dual header region).
        Path truncatedWal = tempDir.resolve("truncated_hdr.wal");
        byte[] prefix = java.util.Arrays.copyOf(Files.readAllBytes(fullWal), 4100);
        Files.write(truncatedWal, prefix);

        assertThrows(IOException.class, () -> LogManager.open(truncatedWal));
        assertEquals(4100L, Files.size(truncatedWal));
        assertArrayEquals(prefix, Files.readAllBytes(truncatedWal));
    }

    @Test
    void validatesCheckpointHeaderReferenceAndSupportsAdvancedFirstLsn() throws IOException {
        Path baseWal = tempDir.resolve("ckpt_base.wal");
        long b1;
        long pw1;
        long ckpt1;
        try (LogManager lm = LogManager.open(baseWal)) {
            b1 = lm.appendBegin(1L);
            pw1 = lm.appendPageWrite(1L, b1, 0, 0, new byte[8], new byte[8]);
            ckpt1 = lm.appendCheckpointEnd(List.of(new LogRecord.ActiveTxnEntry(1L, pw1)));
            lm.flushTo(ckpt1);
            lm.updateHeader(LogSequenceNumber.INITIAL_LSN, ckpt1);
        }

        // 1. Valid CHECKPOINT_END referenced by header opens cleanly.
        try (LogManager valid = LogManager.open(baseWal)) {
            assertEquals(ckpt1, valid.getCheckpointLSN());
            assertEquals(LogRecordType.CHECKPOINT_END, valid.readRecord(ckpt1).type());
        }

        // 2. Valid compacted-style WAL with firstLSN > INITIAL_LSN and checkpointLSN == firstLSN opens cleanly.
        Path compactedWal = tempDir.resolve("compacted_like.wal");
        long compactedFirst = LogSequenceNumber.INITIAL_LSN + 128L;
        byte[] ckptRecBytes = LogRecord.checkpointEnd(
                compactedFirst,
                compactedFirst + LogRecord.checkpointEndTotalLength(0),
                List.of()
        ).encode();
        byte[] hdrRegion = new byte[(int) LogSequenceNumber.WAL_HEADER_REGION_SIZE];
        WalHeader compactedHdr = WalHeader.create(3L, compactedFirst, compactedFirst);
        System.arraycopy(compactedHdr.encodeSlotBytes(), 0, hdrRegion, 0, LogSequenceNumber.HEADER_SLOT_SIZE);
        Files.write(compactedWal, hdrRegion);
        appendRawTail(compactedWal, ckptRecBytes);
        try (LogManager reopenedCompacted = LogManager.open(compactedWal)) {
            assertEquals(compactedFirst, reopenedCompacted.getFirstLSN());
            assertEquals(compactedFirst, reopenedCompacted.getCheckpointLSN());
            assertEquals(LogRecordType.CHECKPOINT_END, reopenedCompacted.readRecord(compactedFirst).type());
        }

        // 3. checkpointLSN beyond EOF (with valid header CRC!) -> IOException, file unmodified
        Path beyondEof = tempDir.resolve("ckpt_beyond_eof.wal");
        Files.copy(baseWal, beyondEof);
        rewriteActiveHeader(beyondEof, 1, 10L, LogSequenceNumber.INITIAL_LSN, ckpt1 + 4096L);
        byte[] beforeBeyondBytes = Files.readAllBytes(beyondEof);
        assertThrows(IOException.class, () -> LogManager.open(beyondEof));
        assertArrayEquals(beforeBeyondBytes, Files.readAllBytes(beyondEof));

        // 4. checkpointLSN pointing to PAGE_WRITE -> IOException, file unmodified
        Path pointsToPw = tempDir.resolve("ckpt_pw.wal");
        Files.copy(baseWal, pointsToPw);
        rewriteActiveHeader(pointsToPw, 1, 10L, LogSequenceNumber.INITIAL_LSN, pw1);
        byte[] beforePwBytes = Files.readAllBytes(pointsToPw);
        assertThrows(IOException.class, () -> LogManager.open(pointsToPw));
        assertArrayEquals(beforePwBytes, Files.readAllBytes(pointsToPw));

        // 5. checkpointLSN pointing into the middle of a record (+ an incomplete tail that must NOT be truncated!)
        Path midRecord = tempDir.resolve("ckpt_mid.wal");
        Files.copy(baseWal, midRecord);
        appendRawTail(midRecord, new byte[]{64, 0, 0, 0, 1, 2, 3, 4}); // trailing incomplete header
        rewriteActiveHeader(midRecord, 1, 10L, LogSequenceNumber.INITIAL_LSN, pw1 + 8);
        byte[] beforeMidBytes = Files.readAllBytes(midRecord);
        assertThrows(IOException.class, () -> LogManager.open(midRecord));
        assertArrayEquals(beforeMidBytes, Files.readAllBytes(midRecord));
    }

    @Test
    void readExactHandlesPartialReadsAndFailsOnRepeatedZeroByteReads() throws IOException {
        Path walPath = tempDir.resolve("read_exact_zero.wal");
        long b1;
        try (LogManager lm = LogManager.open(walPath)) {
            b1 = lm.appendBegin(1L);
            lm.flushTo(b1);
        }

        // Normal partial reads (3 bytes per call) + bounded single 0-byte read must still succeed.
        FaultyWalFileOps partialOps = new FaultyWalFileOps();
        partialOps.maxReadChunkBytes = 3;
        partialOps.zeroReadsBeforeNormalRead = 1;
        try (LogManager lm = LogManager.open(walPath, partialOps)) {
            assertEquals(LogRecordType.BEGIN, lm.readRecord(b1).type());
        }

        // Repeated 0-byte reads exceeding retry budget must fail cleanly with IOException.
        FaultyWalFileOps stallOps = new FaultyWalFileOps();
        stallOps.alwaysReturnZeroReads = true;
        assertThrows(IOException.class, () -> LogManager.open(walPath, stallOps));
    }

    @Test
    void rejectsSignedLongLsnOverflowOnScanCheckpointAndAppendWithoutMutatingWal() throws IOException {
        // 1. WAL with valid header CRC, firstLSN near Long.MAX_VALUE, and complete BEGIN wrapping end LSN -> rejected on open
        long nearMaxBegin = Long.MAX_VALUE - 10L;
        Path scanOverflowWal = tempDir.resolve("overflow_scan.wal");
        byte[] hdrRegion = new byte[(int) LogSequenceNumber.WAL_HEADER_REGION_SIZE];
        System.arraycopy(WalHeader.create(1L, nearMaxBegin, 0L).encodeSlotBytes(), 0,
                hdrRegion, 0, LogSequenceNumber.HEADER_SLOT_SIZE);
        Files.write(scanOverflowWal, hdrRegion);
        appendRawTail(scanOverflowWal, LogRecord.begin(nearMaxBegin, 1L).encode());
        byte[] scanOriginal = Files.readAllBytes(scanOverflowWal);
        assertThrows(IOException.class, () -> LogManager.open(scanOverflowWal));
        assertArrayEquals(scanOriginal, Files.readAllBytes(scanOverflowWal));

        // 2. WAL with valid header CRC, near-max firstLSN, and overflowing CHECKPOINT_END -> rejected on open
        Path ckptOverflowWal = tempDir.resolve("overflow_ckpt.wal");
        Files.write(ckptOverflowWal, hdrRegion);
        int ckptTotal = LogRecord.checkpointEndTotalLength(0);
        byte[] rawCkpt = new byte[ckptTotal];
        ByteBuffer cb = ByteBuffer.wrap(rawCkpt).order(ByteOrder.LITTLE_ENDIAN);
        cb.putInt(0, ckptTotal);
        cb.putLong(4, nearMaxBegin);
        cb.putLong(12, 0L);
        cb.putLong(20, 0L);
        cb.put(28, LogRecordType.CHECKPOINT_END.getCode());
        cb.putInt(32, -1);
        cb.putInt(36, ckptTotal - LogRecord.MIN_WAL_RECORD_SIZE);
        cb.putLong(LogRecord.RECORD_HEADER_SIZE, nearMaxBegin + ckptTotal); // wraps negative
        cb.putInt(LogRecord.RECORD_HEADER_SIZE + 8, 0);
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(rawCkpt, 0, ckptTotal - 8);
        cb.putInt(ckptTotal - 8, (int) crc.getValue());
        cb.putInt(ckptTotal - 4, ckptTotal);
        appendRawTail(ckptOverflowWal, rawCkpt);
        assertThrows(IOException.class, () -> LogManager.open(ckptOverflowWal));

        // 3. Empty WAL with near-max firstLSN rejects overflowing appendBegin / appendCheckpointEnd atomically
        Path appendOverflowWal = tempDir.resolve("overflow_append.wal");
        Files.write(appendOverflowWal, hdrRegion);
        byte[] beforeAppendBytes = Files.readAllBytes(appendOverflowWal);
        try (LogManager lm = LogManager.open(appendOverflowWal)) {
            assertEquals(nearMaxBegin, lm.getNextLSN());
            assertEquals(LogSequenceNumber.WAL_HEADER_REGION_SIZE, lm.getCleanTailFilePos());

            assertThrows(IOException.class, () -> lm.appendBegin(1L));
            assertEquals(nearMaxBegin, lm.getNextLSN());
            assertEquals(LogSequenceNumber.WAL_HEADER_REGION_SIZE, lm.getCleanTailFilePos());
            assertFalse(lm.isUnusable());

            assertThrows(IOException.class, () -> lm.appendCheckpointEnd(List.of()));
            assertEquals(nearMaxBegin, lm.getNextLSN());
            assertEquals(LogSequenceNumber.WAL_HEADER_REGION_SIZE, lm.getCleanTailFilePos());
            assertFalse(lm.isUnusable());
        }
        assertEquals(LogSequenceNumber.WAL_HEADER_REGION_SIZE, Files.size(appendOverflowWal));
        assertArrayEquals(beforeAppendBytes, Files.readAllBytes(appendOverflowWal));

        // 4. Exact Long.MAX_VALUE exclusive end succeeds once, then rejects next append without mutation
        long exactFitFirst = Long.MAX_VALUE - LogRecord.MIN_WAL_RECORD_SIZE;
        Path exactBoundaryWal = tempDir.resolve("exact_max_lsn.wal");
        byte[] exactHdr = new byte[(int) LogSequenceNumber.WAL_HEADER_REGION_SIZE];
        System.arraycopy(WalHeader.create(1L, exactFitFirst, 0L).encodeSlotBytes(), 0,
                exactHdr, 0, LogSequenceNumber.HEADER_SLOT_SIZE);
        Files.write(exactBoundaryWal, exactHdr);
        try (LogManager lm = LogManager.open(exactBoundaryWal)) {
            assertEquals(exactFitFirst, lm.appendBegin(1L));
            assertEquals(Long.MAX_VALUE, lm.getNextLSN());
            assertThrows(IOException.class, () -> lm.appendCommit(1L, exactFitFirst));
            assertEquals(Long.MAX_VALUE, lm.getNextLSN());
            assertEquals(LogSequenceNumber.WAL_HEADER_REGION_SIZE + LogRecord.MIN_WAL_RECORD_SIZE,
                    lm.getCleanTailFilePos());
        }
    }

    private static void rewriteActiveHeader(
            Path walPath,
            int slot,
            long generation,
            long firstLSN,
            long checkpointLSN
    ) throws IOException {
        WalHeader hdr = WalHeader.create(generation, firstLSN, checkpointLSN);
        long offset = slot == 0 ? LogSequenceNumber.HEADER_SLOT_0_OFFSET : LogSequenceNumber.HEADER_SLOT_1_OFFSET;
        try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(hdr.encodeSlotBytes()), offset);
            ch.force(true);
        }
    }

    private static void appendRawTail(Path walPath, byte[] bytes) throws IOException {
        try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(bytes), ch.size());
            ch.force(true);
        }
    }

    private static final class FaultyWalFileOps implements LogManager.WalFileOps {
        volatile boolean failAtomicMove = false;
        volatile boolean failTruncate = false;
        volatile boolean alwaysReturnZeroReads = false;
        volatile int zeroReadsBeforeNormalRead = 0;
        volatile int maxReadChunkBytes = Integer.MAX_VALUE;
        volatile int failNextWriteAfterBytes = -1;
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
                    if (alwaysReturnZeroReads) {
                        return 0;
                    }
                    if (zeroReadsBeforeNormalRead > 0) {
                        zeroReadsBeforeNormalRead--;
                        return 0;
                    }
                    if (dst.remaining() > maxReadChunkBytes) {
                        int savedLimit = dst.limit();
                        dst.limit(dst.position() + maxReadChunkBytes);
                        try {
                            return fc.read(dst, position);
                        } finally {
                            dst.limit(savedLimit);
                        }
                    }
                    return fc.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    int cap = failNextWriteAfterBytes;
                    if (cap >= 0) {
                        failNextWriteAfterBytes = -1;
                        if (cap > 0 && src.remaining() > cap) {
                            byte[] slice = new byte[cap];
                            src.get(slice);
                            fc.write(ByteBuffer.wrap(slice), position);
                        }
                        throw new IOException("Simulated partial WAL write failure");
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
            if (failAtomicMove) {
                throw new AtomicMoveNotSupportedException(source.toString(), target.toString(), "Simulated unsupported atomic move");
            }
            if (replaceExisting) {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        }

        @Override
        public void syncDirectory(Path directory) {
            // No-op in fault test adapter.
        }
    }
}
