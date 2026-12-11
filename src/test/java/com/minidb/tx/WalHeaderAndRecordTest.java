package com.minidb.tx;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalHeaderAndRecordTest {

    @TempDir
    Path tempDir;

    @Test
    void serializesExactAsciiMwalMagicAndAlternatesDualHeaders() throws IOException {
        Path walPath = tempDir.resolve("headers.wal");
        try (LogManager lm = LogManager.open(walPath)) {
            assertEquals(LogSequenceNumber.INITIAL_LSN, lm.getFirstLSN());
            assertEquals(0L, lm.getCheckpointLSN());
            assertEquals(1L, lm.getHeaderGeneration());
            assertEquals(0, lm.getActiveHeaderSlot());

            long lsnBegin = lm.appendBegin(1L);
            long lsnCkpt = lm.appendCheckpointEnd(List.of(new LogRecord.ActiveTxnEntry(1L, lsnBegin)));
            lm.flushTo(lsnCkpt);
            lm.updateHeader(LogSequenceNumber.INITIAL_LSN, lsnCkpt);

            assertEquals(2L, lm.getHeaderGeneration());
            assertEquals(1, lm.getActiveHeaderSlot());
            assertEquals(lsnCkpt, lm.getCheckpointLSN());
        }

        try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.READ)) {
            byte[] magic0 = new byte[4];
            byte[] magic1 = new byte[4];
            ch.read(ByteBuffer.wrap(magic0), LogSequenceNumber.HEADER_SLOT_0_OFFSET);
            ch.read(ByteBuffer.wrap(magic1), LogSequenceNumber.HEADER_SLOT_1_OFFSET);

            assertArrayEquals("MWAL".getBytes(StandardCharsets.US_ASCII), magic0);
            assertArrayEquals("MWAL".getBytes(StandardCharsets.US_ASCII), magic1);
        }
    }

    @Test
    void dualHeaderFallbackHandlesCorruptSlotAndRejectsBothCorrupt() throws IOException {
        Path walPath = tempDir.resolve("dual_fallback.wal");
        long ckptLsn;
        try (LogManager lm = LogManager.open(walPath)) {
            long begin = lm.appendBegin(1L);
            ckptLsn = lm.appendCheckpointEnd(List.of(new LogRecord.ActiveTxnEntry(1L, begin)));
            lm.flushTo(ckptLsn);
            lm.updateHeader(LogSequenceNumber.INITIAL_LSN, ckptLsn); // Slot 1 = gen 2, Slot 0 = gen 1
        }

        // Corrupt Slot 1 CRC (simulating torn newer header write) -> falls back cleanly to Slot 0 (gen 1).
        flipByte(walPath, LogSequenceNumber.HEADER_SLOT_1_OFFSET + 36);
        try (LogManager reopened = LogManager.open(walPath)) {
            assertEquals(1L, reopened.getHeaderGeneration());
            assertEquals(0, reopened.getActiveHeaderSlot());
            assertEquals(0L, reopened.getCheckpointLSN());
        }

        // Now corrupt Slot 0 as well -> both slots invalid -> must fail with IOException and never overwrite.
        long preFailureSize = java.nio.file.Files.size(walPath);
        flipByte(walPath, LogSequenceNumber.HEADER_SLOT_0_OFFSET + 36);
        assertThrows(IOException.class, () -> LogManager.open(walPath));
        assertEquals(preFailureSize, java.nio.file.Files.size(walPath));
    }

    @Test
    void encodesDecodesAndReadsAllEightRecordTypesWithExactLsnProgression() throws IOException {
        Path walPath = tempDir.resolve("all_types.wal");
        long b1, alloc1, pw1, clrPw, clrAlloc, abort1, end1, b2, commit2, end2, ckpt;

        try (LogManager lm = LogManager.open(walPath)) {
            long start = LogSequenceNumber.INITIAL_LSN;
            assertEquals(start, lm.getNextLSN());

            b1 = lm.appendBegin(1L);
            assertEquals(start, b1);

            alloc1 = lm.appendPageAllocate(1L, b1, 1, 1);
            assertEquals(b1 + 48, alloc1);

            byte[] before = new byte[]{1, 2, 3, 4};
            byte[] after = new byte[]{9, 8, 7, 6, 5};
            pw1 = lm.appendPageWrite(1L, alloc1, 1, 64, before, after);
            assertEquals(alloc1 + 52, pw1);

            clrPw = lm.appendClrPageWrite(1L, pw1, alloc1, 1, 64, before);
            assertEquals(pw1 + 48 + 12 + 4 + 5, clrPw);

            clrAlloc = lm.appendClrPageAllocate(1L, clrPw, b1);
            assertEquals(clrPw + 48 + 16 + 4, clrAlloc);

            abort1 = lm.appendAbort(1L, clrAlloc);
            end1 = lm.appendTxEnd(1L, abort1);

            b2 = lm.appendBegin(2L);
            commit2 = lm.appendCommit(2L, b2);
            end2 = lm.appendTxEnd(2L, commit2);

            long b3 = lm.appendBegin(3L);
            ckpt = lm.appendCheckpointEnd(List.of(new LogRecord.ActiveTxnEntry(3L, b3)));

            lm.flushTo(ckpt);
            assertEquals(lm.getNextLSN(), lm.getFlushedLSN());
        }

        try (LogManager reopened = LogManager.open(walPath)) {
            List<LogRecord> all = reopened.readRecordsFrom(LogSequenceNumber.INITIAL_LSN);
            assertEquals(12, all.size());

            assertEquals(LogRecordType.BEGIN, reopened.readRecord(b1).type());
            assertEquals(LogRecordType.PAGE_ALLOCATE, reopened.readRecord(alloc1).type());
            assertEquals(1, reopened.readRecord(alloc1).prevPageCount());

            LogRecord decPw = reopened.readRecord(pw1);
            assertEquals(LogRecordType.PAGE_WRITE, decPw.type());
            assertEquals(64, decPw.offset());
            assertArrayEquals(new byte[]{1, 2, 3, 4}, decPw.beforeImage());
            assertArrayEquals(new byte[]{9, 8, 7, 6, 5}, decPw.afterImage());

            LogRecord decClrPw = reopened.readRecord(clrPw);
            assertEquals(alloc1, decClrPw.undoNextLSN());
            assertEquals(1, decClrPw.pageId());
            assertArrayEquals(new byte[]{1, 2, 3, 4}, decClrPw.afterImage());

            LogRecord decClrAlloc = reopened.readRecord(clrAlloc);
            assertEquals(Constants.INVALID_PAGE_ID, decClrAlloc.pageId());
            assertEquals(0, decClrAlloc.afterImage().length);
            assertEquals(b1, decClrAlloc.undoNextLSN());

            assertEquals(LogRecordType.ABORT, reopened.readRecord(abort1).type());
            assertEquals(LogRecordType.TX_END, reopened.readRecord(end1).type());
            assertEquals(LogRecordType.COMMIT, reopened.readRecord(commit2).type());
            assertEquals(LogRecordType.TX_END, reopened.readRecord(end2).type());

            LogRecord decCkpt = reopened.readRecord(ckpt);
            assertEquals(LogRecordType.CHECKPOINT_END, decCkpt.type());
            assertEquals(ckpt + decCkpt.totalLength(), decCkpt.redoLSN());
            assertEquals(1, decCkpt.activeTransactions().size());
        }
    }

    @Test
    void rejectsMalformedIdentifiersPayloadsAndSizesOnDecode() {
        long lsn = LogSequenceNumber.INITIAL_LSN;
        long prev = lsn;
        long nextLsn = lsn + 64;

        // 1. Invalid txnId / pageId / prevLSN combinations
        byte[] beginZeroTxn = rawRecord(LogRecord.MIN_WAL_RECORD_SIZE, lsn, 0L, 0L, LogRecordType.BEGIN.getCode(), -1, 0);
        assertThrows(IOException.class, () -> LogRecord.decode(beginZeroTxn, lsn, lsn));

        byte[] beginWithPage = rawRecord(LogRecord.MIN_WAL_RECORD_SIZE, lsn, 0L, 1L, LogRecordType.BEGIN.getCode(), 5, 0);
        assertThrows(IOException.class, () -> LogRecord.decode(beginWithPage, lsn, lsn));

        byte[] beginNonZeroPrev = rawRecord(LogRecord.MIN_WAL_RECORD_SIZE, nextLsn, prev, 1L, LogRecordType.BEGIN.getCode(), -1, 0);
        assertThrows(IOException.class, () -> LogRecord.decode(beginNonZeroPrev, nextLsn, lsn));

        byte[] ckptWithTxn = rawRecordWithCustomCheckpoint(nextLsn, 1L, 0L, nextLsn + 60, List.of());
        assertThrows(IOException.class, () -> LogRecord.decode(ckptWithTxn, nextLsn, lsn));

        byte[] commitZeroPrev = rawRecord(LogRecord.MIN_WAL_RECORD_SIZE, nextLsn, 0L, 1L, LogRecordType.COMMIT.getCode(), -1, 0);
        assertThrows(IOException.class, () -> LogRecord.decode(commitZeroPrev, nextLsn, lsn));

        // 2. PAGE_ALLOCATE wrong payload length and pageId != prevPageCount
        byte[] allocBadLen = LogRecord.pageAllocate(nextLsn, prev, 1L, 0, 0).encode();
        ByteBuffer.wrap(allocBadLen).order(ByteOrder.LITTLE_ENDIAN).putInt(32, 3); // pageId=3 != prevPageCount=0
        resignTrailer(allocBadLen);
        assertThrows(IOException.class, () -> LogRecord.decode(allocBadLen, nextLsn, lsn));

        // 3. PAGE_WRITE slice-length mismatch and out-of-page range
        byte[] pwValid = LogRecord.pageWrite(nextLsn, prev, 1L, 0, 4090, new byte[4], new byte[4]).encode();
        ByteBuffer pwBuf = ByteBuffer.wrap(pwValid).order(ByteOrder.LITTLE_ENDIAN);
        pwBuf.putInt(44, 5); // declared beforeLen=5 != actual 4 -> payloadLength != 12+5+4
        resignTrailer(pwValid);
        assertThrows(IOException.class, () -> LogRecord.decode(pwValid, nextLsn, lsn));

        byte[] pwOob = LogRecord.pageWrite(nextLsn, prev, 1L, 0, 4094, new byte[2], new byte[2]).encode();
        ByteBuffer.wrap(pwOob).order(ByteOrder.LITTLE_ENDIAN).putInt(40, 4095); // 4095 + 2 > 4096
        resignTrailer(pwOob);
        assertThrows(IOException.class, () -> LogRecord.decode(pwOob, nextLsn, lsn));

        // 4. CLR slice-length mismatch, out-of-page range, and invalid allocation CLR
        byte[] clrOob = LogRecord.clrPageWrite(nextLsn, prev, 1L, prev, 0, 4090, new byte[4]).encode();
        ByteBuffer.wrap(clrOob).order(ByteOrder.LITTLE_ENDIAN).putInt(48, 4094); // 4094 + 4 > 4096
        resignTrailer(clrOob);
        assertThrows(IOException.class, () -> LogRecord.decode(clrOob, nextLsn, lsn));

        byte[] clrBadSlice = LogRecord.clrPageWrite(nextLsn, prev, 1L, prev, 0, 10, new byte[4]).encode();
        ByteBuffer.wrap(clrBadSlice).order(ByteOrder.LITTLE_ENDIAN).putInt(52, 3); // afterLen=3 != actual
        resignTrailer(clrBadSlice);
        assertThrows(IOException.class, () -> LogRecord.decode(clrBadSlice, nextLsn, lsn));

        byte[] clrAllocNonEmpty = LogRecord.clrPageWrite(nextLsn, prev, 1L, prev, 0, 0, new byte[4]).encode();
        ByteBuffer.wrap(clrAllocNonEmpty).order(ByteOrder.LITTLE_ENDIAN).putInt(32, -1); // pageId=-1 requires empty slice
        resignTrailer(clrAllocNonEmpty);
        assertThrows(IOException.class, () -> LogRecord.decode(clrAllocNonEmpty, nextLsn, lsn));

        // 5. CHECKPOINT_END incorrect redoLSN, duplicate txnIds, lastLSN >= ckptLSN, oversized payload
        byte[] badRedo = rawRecordWithCustomCheckpoint(nextLsn, 0L, 0L, nextLsn + 999, List.of());
        assertThrows(IOException.class, () -> LogRecord.decode(badRedo, nextLsn, lsn));

        int dupLen = LogRecord.checkpointEndTotalLength(2);
        byte[] dupTxn = rawRecordWithCustomCheckpoint(
                nextLsn, 0L, 0L, nextLsn + dupLen,
                List.of(new LogRecord.ActiveTxnEntry(1L, lsn), new LogRecord.ActiveTxnEntry(1L, lsn))
        );
        assertThrows(IOException.class, () -> LogRecord.decode(dupTxn, nextLsn, lsn));

        int singleLen = LogRecord.checkpointEndTotalLength(1);
        byte[] futureLast = rawRecordWithCustomCheckpoint(
                nextLsn, 0L, 0L, nextLsn + singleLen,
                List.of(new LogRecord.ActiveTxnEntry(1L, nextLsn))
        );
        assertThrows(IOException.class, () -> LogRecord.decode(futureLast, nextLsn, lsn));

        // Oversized CHECKPOINT_END header (> MAX_WAL_RECORD_SIZE)
        byte[] oversizedHeader = new byte[LogRecord.RECORD_HEADER_SIZE];
        ByteBuffer oh = ByteBuffer.wrap(oversizedHeader).order(ByteOrder.LITTLE_ENDIAN);
        oh.putInt(0, LogRecord.MAX_WAL_RECORD_SIZE + 16);
        oh.putLong(4, nextLsn);
        oh.put(28, LogRecordType.CHECKPOINT_END.getCode());
        oh.putInt(32, -1);
        oh.putInt(36, LogRecord.MAX_WAL_RECORD_SIZE + 16 - LogRecord.MIN_WAL_RECORD_SIZE);
        assertThrows(IOException.class, () -> LogRecord.validateHeader(oversizedHeader, nextLsn, lsn));

        // 6. CHECKPOINT_END overflowing redoLSN (factory IAE + raw binary wrapped redoLSN IOException)
        long ckptNearMax = Long.MAX_VALUE - 20L;
        assertThrows(IllegalArgumentException.class, () ->
                LogRecord.checkpointEnd(ckptNearMax, ckptNearMax + 60L, List.of()));
        byte[] wrappedCkpt = rawRecordWithCustomCheckpoint(ckptNearMax, 0L, 0L, ckptNearMax + 60L, List.of());
        assertThrows(IOException.class, () -> LogRecord.decode(wrappedCkpt, ckptNearMax, ckptNearMax));
    }

    private static byte[] rawRecord(int totalLen, long lsn, long prevLSN, long txnId, byte typeCode, int pageId, int payloadLen) {
        byte[] bytes = new byte[totalLen];
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(0, totalLen);
        buf.putLong(4, lsn);
        buf.putLong(12, prevLSN);
        buf.putLong(20, txnId);
        buf.put(28, typeCode);
        buf.putInt(32, pageId);
        buf.putInt(36, payloadLen);
        resignTrailer(bytes);
        return bytes;
    }

    private static byte[] rawRecordWithCustomCheckpoint(
            long lsn,
            long txnId,
            long prevLSN,
            long redoLSN,
            List<LogRecord.ActiveTxnEntry> entries
    ) {
        int payloadLen = 12 + 16 * entries.size();
        int totalLen = LogRecord.MIN_WAL_RECORD_SIZE + payloadLen;
        byte[] bytes = new byte[totalLen];
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(0, totalLen);
        buf.putLong(4, lsn);
        buf.putLong(12, prevLSN);
        buf.putLong(20, txnId);
        buf.put(28, LogRecordType.CHECKPOINT_END.getCode());
        buf.putInt(32, -1);
        buf.putInt(36, payloadLen);
        buf.position(LogRecord.RECORD_HEADER_SIZE);
        buf.putLong(redoLSN);
        buf.putInt(entries.size());
        for (LogRecord.ActiveTxnEntry e : entries) {
            buf.putLong(e.txnId());
            buf.putLong(e.lastLSN());
        }
        resignTrailer(bytes);
        return bytes;
    }

    private static void resignTrailer(byte[] recordBytes) {
        int trailerPos = recordBytes.length - 8;
        CRC32 crc = new CRC32();
        crc.update(recordBytes, 0, trailerPos);
        ByteBuffer buf = ByteBuffer.wrap(recordBytes).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(trailerPos, (int) crc.getValue());
        buf.putInt(trailerPos + 4, recordBytes.length);
    }

    private static void flipByte(Path path, long offset) throws IOException {
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.allocate(1);
            assertEquals(1, ch.read(one, offset));
            one.flip();
            byte flipped = (byte) (one.get(0) ^ 0xFF);
            ch.write(ByteBuffer.wrap(new byte[]{flipped}), offset);
            ch.force(true);
        }
    }
}
