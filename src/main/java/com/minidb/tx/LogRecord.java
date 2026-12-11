package com.minidb.tx;

import com.minidb.common.Constants;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.zip.CRC32;

/**
 * Binary-serializable Write-Ahead Log record covering transaction lifecycle events, physical page
 * operations, compensation log records (CLRs), and checkpoints.
 *
 * <p><strong>Framing ({@code LITTLE_ENDIAN}):</strong>
 * {@code 40}-byte header ({@code totalLength, lsn, prevLSN, txnId, type, reserved[3], pageId, payloadLength})
 * + {@code payloadLength} bytes + {@code 8}-byte trailer ({@code crc32, backLength}).
 */
public final class LogRecord {

    public static final int RECORD_HEADER_SIZE = 40;
    public static final int RECORD_TRAILER_SIZE = 8;
    public static final int MIN_WAL_RECORD_SIZE = RECORD_HEADER_SIZE + RECORD_TRAILER_SIZE; // 48
    public static final int MAX_WAL_RECORD_SIZE = 16 * 1024 * 1024; // 16 MiB
    public static final int MAX_PAYLOAD_SIZE = MAX_WAL_RECORD_SIZE - MIN_WAL_RECORD_SIZE; // 16,777,168

    public static final int MAX_PAGE_WRITE_PAYLOAD_SIZE = 12 + 2 * Constants.PAGE_SIZE; // 8204
    public static final int MAX_CLR_PAYLOAD_SIZE = 16 + Constants.PAGE_SIZE; // 4112
    public static final int MAX_CHECKPOINT_ACTIVE_TXNS = (MAX_PAYLOAD_SIZE - 12) / 16; // 1,048,572

    private static final int TOTAL_LENGTH_OFFSET = 0;
    private static final int LSN_OFFSET = 4;
    private static final int PREV_LSN_OFFSET = 12;
    private static final int TXN_ID_OFFSET = 20;
    private static final int TYPE_OFFSET = 28;
    private static final int RESERVED_0_OFFSET = 29;
    private static final int RESERVED_1_OFFSET = 30;
    private static final int RESERVED_2_OFFSET = 31;
    private static final int PAGE_ID_OFFSET = 32;
    private static final int PAYLOAD_LENGTH_OFFSET = 36;

    private static final byte[] EMPTY_BYTES = new byte[0];

    public record ActiveTxnEntry(long txnId, long lastLSN) {
        public ActiveTxnEntry {
            if (txnId < 1L) {
                throw new IllegalArgumentException("Active transaction txnId must be >= 1, got " + txnId);
            }
            if (lastLSN < LogSequenceNumber.INITIAL_LSN) {
                throw new IllegalArgumentException(
                        "Active transaction lastLSN must be >= " + LogSequenceNumber.INITIAL_LSN + ", got " + lastLSN
                );
            }
        }
    }

    private final long lsn;
    private final long prevLSN;
    private final long txnId;
    private final LogRecordType type;
    private final int pageId;
    private final int offset;
    private final byte[] beforeImage;
    private final byte[] afterImage;
    private final int prevPageCount;
    private final long undoNextLSN;
    private final long redoLSN;
    private final List<ActiveTxnEntry> activeTransactions;

    private LogRecord(
            long lsn,
            long prevLSN,
            long txnId,
            LogRecordType type,
            int pageId,
            int offset,
            byte[] beforeImage,
            byte[] afterImage,
            int prevPageCount,
            long undoNextLSN,
            long redoLSN,
            List<ActiveTxnEntry> activeTransactions
    ) {
        this.lsn = lsn;
        this.prevLSN = prevLSN;
        this.txnId = txnId;
        this.type = Objects.requireNonNull(type, "type must not be null");
        this.pageId = pageId;
        this.offset = offset;
        this.beforeImage = beforeImage;
        this.afterImage = afterImage;
        this.prevPageCount = prevPageCount;
        this.undoNextLSN = undoNextLSN;
        this.redoLSN = redoLSN;
        this.activeTransactions = List.copyOf(activeTransactions);
    }

    public static LogRecord begin(long lsn, long txnId) {
        LogSequenceNumber.requireValid(lsn, "lsn");
        requirePositiveTxnId(txnId);
        return new LogRecord(lsn, 0L, txnId, LogRecordType.BEGIN, -1, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
    }

    public static LogRecord commit(long lsn, long prevLSN, long txnId) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        return new LogRecord(lsn, prevLSN, txnId, LogRecordType.COMMIT, -1, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
    }

    public static LogRecord abort(long lsn, long prevLSN, long txnId) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        return new LogRecord(lsn, prevLSN, txnId, LogRecordType.ABORT, -1, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
    }

    public static LogRecord txEnd(long lsn, long prevLSN, long txnId) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        return new LogRecord(lsn, prevLSN, txnId, LogRecordType.TX_END, -1, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
    }

    public static LogRecord pageAllocate(long lsn, long prevLSN, long txnId, int pageId, int prevPageCount) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        if (pageId < 0 || prevPageCount < 0 || pageId != prevPageCount) {
            throw new IllegalArgumentException(
                    "Append-only PAGE_ALLOCATE requires pageId == prevPageCount >= 0, got pageId="
                            + pageId + ", prevPageCount=" + prevPageCount
            );
        }
        return new LogRecord(
                lsn, prevLSN, txnId, LogRecordType.PAGE_ALLOCATE, pageId, 0, EMPTY_BYTES, EMPTY_BYTES,
                prevPageCount, 0L, 0L, List.of()
        );
    }

    public static LogRecord pageWrite(
            long lsn,
            long prevLSN,
            long txnId,
            int pageId,
            int offset,
            byte[] beforeImage,
            byte[] afterImage
    ) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        Objects.requireNonNull(beforeImage, "beforeImage must not be null");
        Objects.requireNonNull(afterImage, "afterImage must not be null");
        if (pageId < 0) {
            throw new IllegalArgumentException("PAGE_WRITE requires pageId >= 0, got " + pageId);
        }
        validatePageSpan(offset, beforeImage.length, afterImage.length);
        return new LogRecord(
                lsn, prevLSN, txnId, LogRecordType.PAGE_WRITE, pageId, offset,
                beforeImage.clone(), afterImage.clone(), 0, 0L, 0L, List.of()
        );
    }

    public static LogRecord clrPageWrite(
            long lsn,
            long prevLSN,
            long txnId,
            long undoNextLSN,
            int pageId,
            int offset,
            byte[] afterImage
    ) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        Objects.requireNonNull(afterImage, "afterImage must not be null");
        if (undoNextLSN != 0L && (undoNextLSN < LogSequenceNumber.INITIAL_LSN || undoNextLSN >= lsn)) {
            throw new IllegalArgumentException("Invalid undoNextLSN=" + undoNextLSN + " for CLR at lsn=" + lsn);
        }
        if (pageId < 0) {
            throw new IllegalArgumentException("Page-write CLR requires pageId >= 0, got " + pageId);
        }
        if (offset < 0 || offset >= Constants.PAGE_SIZE
                || afterImage.length < 1 || afterImage.length > Constants.PAGE_SIZE
                || offset + afterImage.length > Constants.PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "Invalid CLR page span: offset=" + offset + ", afterLen=" + afterImage.length
            );
        }
        return new LogRecord(
                lsn, prevLSN, txnId, LogRecordType.CLR, pageId, offset,
                EMPTY_BYTES, afterImage.clone(), 0, undoNextLSN, 0L, List.of()
        );
    }

    public static LogRecord clrPageAllocate(long lsn, long prevLSN, long txnId, long undoNextLSN) {
        validateContinuationHeaderArgs(lsn, prevLSN, txnId);
        if (undoNextLSN != 0L && (undoNextLSN < LogSequenceNumber.INITIAL_LSN || undoNextLSN >= lsn)) {
            throw new IllegalArgumentException("Invalid undoNextLSN=" + undoNextLSN + " for CLR at lsn=" + lsn);
        }
        return new LogRecord(
                lsn, prevLSN, txnId, LogRecordType.CLR, Constants.INVALID_PAGE_ID, 0,
                EMPTY_BYTES, EMPTY_BYTES, 0, undoNextLSN, 0L, List.of()
        );
    }

    public static LogRecord checkpointEnd(long lsn, long redoLSN, List<ActiveTxnEntry> activeTransactions) {
        LogSequenceNumber.requireValid(lsn, "lsn");
        Objects.requireNonNull(activeTransactions, "activeTransactions must not be null");
        if (activeTransactions.size() > MAX_CHECKPOINT_ACTIVE_TXNS) {
            throw new IllegalArgumentException(
                    "Active transaction count exceeds MAX_CHECKPOINT_ACTIVE_TXNS (" + MAX_CHECKPOINT_ACTIVE_TXNS + ")"
            );
        }
        int expectedTotal = checkpointEndTotalLength(activeTransactions.size());
        long expectedRedo;
        try {
            expectedRedo = Math.addExact(lsn, (long) expectedTotal);
        } catch (ArithmeticException ex) {
            throw new IllegalArgumentException(
                    "CHECKPOINT_END redoLSN overflows signed long for lsn=" + lsn + ", totalLength=" + expectedTotal,
                    ex
            );
        }
        if (redoLSN != expectedRedo) {
            throw new IllegalArgumentException(
                    "CHECKPOINT_END redoLSN (" + redoLSN + ") must equal lsn + totalLength (" + expectedRedo + ")"
            );
        }
        Set<Long> seenIds = new HashSet<>(activeTransactions.size() * 2);
        for (ActiveTxnEntry entry : activeTransactions) {
            Objects.requireNonNull(entry, "activeTransactions entry must not be null");
            if (!seenIds.add(entry.txnId())) {
                throw new IllegalArgumentException("Duplicate active txnId in CHECKPOINT_END: " + entry.txnId());
            }
            if (entry.lastLSN() >= lsn) {
                throw new IllegalArgumentException(
                        "Active txn " + entry.txnId() + " lastLSN (" + entry.lastLSN()
                                + ") must be < CHECKPOINT_END lsn (" + lsn + ")"
                );
            }
        }
        return new LogRecord(
                lsn, 0L, 0L, LogRecordType.CHECKPOINT_END, -1, 0,
                EMPTY_BYTES, EMPTY_BYTES, 0, 0L, redoLSN, activeTransactions
        );
    }

    public static int checkpointEndTotalLength(int activeTxnCount) {
        if (activeTxnCount < 0 || activeTxnCount > MAX_CHECKPOINT_ACTIVE_TXNS) {
            throw new IllegalArgumentException("Invalid activeTxnCount: " + activeTxnCount);
        }
        return MIN_WAL_RECORD_SIZE + 12 + (16 * activeTxnCount);
    }

    public int payloadLength() {
        return switch (type) {
            case BEGIN, COMMIT, ABORT, TX_END -> 0;
            case PAGE_ALLOCATE -> 4;
            case PAGE_WRITE -> 12 + beforeImage.length + afterImage.length;
            case CLR -> pageId == Constants.INVALID_PAGE_ID ? 16 : 16 + afterImage.length;
            case CHECKPOINT_END -> 12 + (16 * activeTransactions.size());
        };
    }

    public int totalLength() {
        return MIN_WAL_RECORD_SIZE + payloadLength();
    }

    public byte[] encode() {
        int payloadLen = payloadLength();
        int totalLen = MIN_WAL_RECORD_SIZE + payloadLen;
        byte[] bytes = new byte[totalLen];
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);

        buf.putInt(TOTAL_LENGTH_OFFSET, totalLen);
        buf.putLong(LSN_OFFSET, lsn);
        buf.putLong(PREV_LSN_OFFSET, prevLSN);
        buf.putLong(TXN_ID_OFFSET, txnId);
        buf.put(TYPE_OFFSET, type.getCode());
        buf.put(RESERVED_0_OFFSET, (byte) 0);
        buf.put(RESERVED_1_OFFSET, (byte) 0);
        buf.put(RESERVED_2_OFFSET, (byte) 0);
        buf.putInt(PAGE_ID_OFFSET, pageId);
        buf.putInt(PAYLOAD_LENGTH_OFFSET, payloadLen);

        buf.position(RECORD_HEADER_SIZE);
        switch (type) {
            case BEGIN, COMMIT, ABORT, TX_END -> { }
            case PAGE_ALLOCATE -> buf.putInt(prevPageCount);
            case PAGE_WRITE -> {
                buf.putInt(offset);
                buf.putInt(beforeImage.length);
                buf.putInt(afterImage.length);
                buf.put(beforeImage);
                buf.put(afterImage);
            }
            case CLR -> {
                buf.putLong(undoNextLSN);
                buf.putInt(offset);
                buf.putInt(afterImage.length);
                if (afterImage.length > 0) {
                    buf.put(afterImage);
                }
            }
            case CHECKPOINT_END -> {
                buf.putLong(redoLSN);
                buf.putInt(activeTransactions.size());
                for (ActiveTxnEntry entry : activeTransactions) {
                    buf.putLong(entry.txnId());
                    buf.putLong(entry.lastLSN());
                }
            }
        }

        int trailerOffset = RECORD_HEADER_SIZE + payloadLen;
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, trailerOffset);
        buf.putInt(trailerOffset, (int) crc.getValue());
        buf.putInt(trailerOffset + 4, totalLen);
        return bytes;
    }

    /**
     * Validates the 40-byte WAL record header before checking whether trailing bytes form a
     * plausible incomplete tail or a complete record.
     *
     * @return validated {@code totalLength}
     * @throws IOException if any header field, identifier, LSN, or length limit is invalid
     */
    public static int validateHeader(byte[] headerBytes, long expectedLSN, long headerFirstLSN) throws IOException {
        Objects.requireNonNull(headerBytes, "headerBytes must not be null");
        if (headerBytes.length < RECORD_HEADER_SIZE) {
            throw new IOException("Expected at least " + RECORD_HEADER_SIZE + " header bytes, got " + headerBytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(headerBytes).order(ByteOrder.LITTLE_ENDIAN);
        int totalLen = buf.getInt(TOTAL_LENGTH_OFFSET);
        if (totalLen == 0) {
            throw new IOException("Corrupted WAL record at LSN " + expectedLSN + ": zero totalLength");
        }
        if (totalLen < MIN_WAL_RECORD_SIZE || totalLen > MAX_WAL_RECORD_SIZE) {
            throw new IOException(
                    "Corrupted WAL record at LSN " + expectedLSN + ": invalid totalLength=" + totalLen
            );
        }

        long lsn = buf.getLong(LSN_OFFSET);
        if (lsn != expectedLSN || lsn < LogSequenceNumber.INITIAL_LSN || lsn < headerFirstLSN) {
            throw new IOException(
                    "Corrupted WAL record header: expected LSN " + expectedLSN + ", got " + lsn
            );
        }
        try {
            Math.addExact(lsn, (long) totalLen);
        } catch (ArithmeticException ex) {
            throw new IOException(
                    "Corrupted WAL record header at LSN " + lsn + ": end LSN overflows signed long",
                    ex
            );
        }

        long prevLSN = buf.getLong(PREV_LSN_OFFSET);
        long txnId = buf.getLong(TXN_ID_OFFSET);
        byte typeCode = buf.get(TYPE_OFFSET);
        byte r0 = buf.get(RESERVED_0_OFFSET);
        byte r1 = buf.get(RESERVED_1_OFFSET);
        byte r2 = buf.get(RESERVED_2_OFFSET);
        int pageId = buf.getInt(PAGE_ID_OFFSET);
        int payloadLen = buf.getInt(PAYLOAD_LENGTH_OFFSET);

        if (r0 != 0 || r1 != 0 || r2 != 0) {
            throw new IOException("Corrupted WAL record header at LSN " + lsn + ": non-zero reserved bytes");
        }
        if (payloadLen < 0 || payloadLen > MAX_PAYLOAD_SIZE || (long) totalLen != (long) MIN_WAL_RECORD_SIZE + payloadLen) {
            throw new IOException(
                    "Corrupted WAL record header at LSN " + lsn + ": inconsistent totalLength="
                            + totalLen + ", payloadLength=" + payloadLen
            );
        }
        if (txnId < 0L) {
            throw new IOException("Corrupted WAL record header at LSN " + lsn + ": negative txnId=" + txnId);
        }

        LogRecordType type;
        try {
            type = LogRecordType.fromCode(typeCode);
        } catch (IllegalArgumentException ex) {
            throw new IOException("Corrupted WAL record header at LSN " + lsn + ": " + ex.getMessage(), ex);
        }

        switch (type) {
            case BEGIN -> {
                if (txnId < 1L || prevLSN != 0L || pageId != Constants.INVALID_PAGE_ID || payloadLen != 0) {
                    throw new IOException("Corrupted BEGIN header at LSN " + lsn);
                }
            }
            case COMMIT, ABORT, TX_END -> {
                if (txnId < 1L || !isValidPriorLSN(prevLSN, lsn)
                        || pageId != Constants.INVALID_PAGE_ID || payloadLen != 0) {
                    throw new IOException("Corrupted " + type + " header at LSN " + lsn);
                }
            }
            case PAGE_ALLOCATE -> {
                if (txnId < 1L || !isValidPriorLSN(prevLSN, lsn) || pageId < 0 || payloadLen != 4) {
                    throw new IOException("Corrupted PAGE_ALLOCATE header at LSN " + lsn);
                }
            }
            case PAGE_WRITE -> {
                if (txnId < 1L || !isValidPriorLSN(prevLSN, lsn) || pageId < 0
                        || payloadLen < 12 || payloadLen > MAX_PAGE_WRITE_PAYLOAD_SIZE) {
                    throw new IOException("Corrupted PAGE_WRITE header at LSN " + lsn);
                }
            }
            case CLR -> {
                if (txnId < 1L || !isValidPriorLSN(prevLSN, lsn) || pageId < Constants.INVALID_PAGE_ID) {
                    throw new IOException("Corrupted CLR header at LSN " + lsn);
                }
                if (pageId == Constants.INVALID_PAGE_ID) {
                    if (payloadLen != 16) {
                        throw new IOException("Corrupted allocation CLR payloadLength=" + payloadLen + " at LSN " + lsn);
                    }
                } else {
                    if (payloadLen < 17 || payloadLen > MAX_CLR_PAYLOAD_SIZE) {
                        throw new IOException("Corrupted CLR payloadLength=" + payloadLen + " at LSN " + lsn);
                    }
                }
            }
            case CHECKPOINT_END -> {
                if (txnId != 0L || prevLSN != 0L || pageId != Constants.INVALID_PAGE_ID
                        || payloadLen < 12 || (payloadLen - 12) % 16 != 0) {
                    throw new IOException("Corrupted CHECKPOINT_END header at LSN " + lsn);
                }
            }
        }
        return totalLen;
    }

    /**
     * Decodes a complete WAL record buffer, validating header, CRC32, trailing backLength,
     * and all per-record-type payload invariants.
     */
    public static LogRecord decode(byte[] recordBytes, long expectedLSN, long headerFirstLSN) throws IOException {
        Objects.requireNonNull(recordBytes, "recordBytes must not be null");
        if (recordBytes.length < MIN_WAL_RECORD_SIZE || recordBytes.length > MAX_WAL_RECORD_SIZE) {
            throw new IOException("Invalid WAL record byte length: " + recordBytes.length);
        }
        int totalLen = validateHeader(recordBytes, expectedLSN, headerFirstLSN);
        if (recordBytes.length != totalLen) {
            throw new IOException(
                    "Truncated WAL record buffer at LSN " + expectedLSN
                            + ": expected " + totalLen + " bytes, got " + recordBytes.length
            );
        }

        ByteBuffer buf = ByteBuffer.wrap(recordBytes).order(ByteOrder.LITTLE_ENDIAN);
        int payloadLen = buf.getInt(PAYLOAD_LENGTH_OFFSET);
        int trailerOffset = RECORD_HEADER_SIZE + payloadLen;

        CRC32 crc = new CRC32();
        crc.update(recordBytes, 0, trailerOffset);
        int expectedCrc = (int) crc.getValue();
        int storedCrc = buf.getInt(trailerOffset);
        if (storedCrc != expectedCrc) {
            throw new IOException(
                    "Corrupted WAL record at LSN " + expectedLSN + ": CRC32 mismatch"
            );
        }
        int backLength = buf.getInt(trailerOffset + 4);
        if (backLength != totalLen) {
            throw new IOException(
                    "Corrupted WAL record at LSN " + expectedLSN + ": backLength="
                            + backLength + " != totalLength=" + totalLen
            );
        }

        long lsn = buf.getLong(LSN_OFFSET);
        long prevLSN = buf.getLong(PREV_LSN_OFFSET);
        long txnId = buf.getLong(TXN_ID_OFFSET);
        LogRecordType type = LogRecordType.fromCode(buf.get(TYPE_OFFSET));
        int pageId = buf.getInt(PAGE_ID_OFFSET);

        buf.position(RECORD_HEADER_SIZE);
        return switch (type) {
            case BEGIN -> new LogRecord(lsn, prevLSN, txnId, type, pageId, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
            case COMMIT, ABORT, TX_END ->
                    new LogRecord(lsn, prevLSN, txnId, type, pageId, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, 0L, List.of());
            case PAGE_ALLOCATE -> {
                int prevPageCount = buf.getInt();
                if (prevPageCount < 0 || pageId != prevPageCount) {
                    throw new IOException(
                            "Corrupted PAGE_ALLOCATE payload at LSN " + lsn
                                    + ": pageId=" + pageId + ", prevPageCount=" + prevPageCount
                    );
                }
                yield new LogRecord(lsn, prevLSN, txnId, type, pageId, 0, EMPTY_BYTES, EMPTY_BYTES, prevPageCount, 0L, 0L, List.of());
            }
            case PAGE_WRITE -> {
                int offset = buf.getInt();
                int beforeLen = buf.getInt();
                int afterLen = buf.getInt();
                if ((long) payloadLen != 12L + beforeLen + afterLen) {
                    throw new IOException("Corrupted PAGE_WRITE slice lengths at LSN " + lsn);
                }
                try {
                    validatePageSpan(offset, beforeLen, afterLen);
                } catch (IllegalArgumentException ex) {
                    throw new IOException("Corrupted PAGE_WRITE range at LSN " + lsn + ": " + ex.getMessage(), ex);
                }
                byte[] before = new byte[beforeLen];
                byte[] after = new byte[afterLen];
                buf.get(before);
                buf.get(after);
                yield new LogRecord(lsn, prevLSN, txnId, type, pageId, offset, before, after, 0, 0L, 0L, List.of());
            }
            case CLR -> {
                long undoNextLSN = buf.getLong();
                int offset = buf.getInt();
                int afterLen = buf.getInt();
                if (undoNextLSN != 0L && (undoNextLSN < LogSequenceNumber.INITIAL_LSN || undoNextLSN >= lsn)) {
                    throw new IOException("Corrupted CLR undoNextLSN=" + undoNextLSN + " at LSN " + lsn);
                }
                if ((long) payloadLen != 16L + afterLen) {
                    throw new IOException("Corrupted CLR slice length at LSN " + lsn);
                }
                if (pageId == Constants.INVALID_PAGE_ID) {
                    if (offset != 0 || afterLen != 0) {
                        throw new IOException("Corrupted allocation CLR payload at LSN " + lsn);
                    }
                    yield new LogRecord(lsn, prevLSN, txnId, type, pageId, 0, EMPTY_BYTES, EMPTY_BYTES, 0, undoNextLSN, 0L, List.of());
                }
                if (offset < 0 || offset >= Constants.PAGE_SIZE
                        || afterLen < 1 || afterLen > Constants.PAGE_SIZE
                        || offset + afterLen > Constants.PAGE_SIZE) {
                    throw new IOException("Corrupted CLR page span at LSN " + lsn);
                }
                byte[] after = new byte[afterLen];
                buf.get(after);
                yield new LogRecord(lsn, prevLSN, txnId, type, pageId, offset, EMPTY_BYTES, after, 0, undoNextLSN, 0L, List.of());
            }
            case CHECKPOINT_END -> {
                long redoLSN = buf.getLong();
                int activeCount = buf.getInt();
                if (activeCount < 0 || activeCount > MAX_CHECKPOINT_ACTIVE_TXNS
                        || 12L + 16L * activeCount != payloadLen) {
                    throw new IOException("Corrupted CHECKPOINT_END payload size at LSN " + lsn);
                }
                long expectedRedo;
                try {
                    expectedRedo = Math.addExact(lsn, (long) totalLen);
                } catch (ArithmeticException ex) {
                    throw new IOException(
                            "Corrupted CHECKPOINT_END at LSN " + lsn + ": redoLSN overflows signed long",
                            ex
                    );
                }
                if (redoLSN != expectedRedo) {
                    throw new IOException(
                            "Corrupted CHECKPOINT_END at LSN " + lsn
                                    + ": redoLSN=" + redoLSN + " != expected " + expectedRedo
                    );
                }
                List<ActiveTxnEntry> entries = new ArrayList<>(activeCount);
                Set<Long> seenTxnIds = new HashSet<>(activeCount * 2);
                for (int i = 0; i < activeCount; i++) {
                    long entryTxnId = buf.getLong();
                    long entryLastLsn = buf.getLong();
                    if (entryTxnId < 1L) {
                        throw new IOException("Corrupted CHECKPOINT_END entry txnId=" + entryTxnId);
                    }
                    if (!seenTxnIds.add(entryTxnId)) {
                        throw new IOException("Corrupted CHECKPOINT_END duplicate txnId=" + entryTxnId);
                    }
                    if (entryLastLsn < headerFirstLSN || entryLastLsn < LogSequenceNumber.INITIAL_LSN || entryLastLsn >= lsn) {
                        throw new IOException(
                                "Corrupted CHECKPOINT_END entry lastLSN=" + entryLastLsn
                                        + " for txnId=" + entryTxnId + " at checkpoint LSN " + lsn
                        );
                    }
                    entries.add(new ActiveTxnEntry(entryTxnId, entryLastLsn));
                }
                yield new LogRecord(lsn, prevLSN, txnId, type, pageId, 0, EMPTY_BYTES, EMPTY_BYTES, 0, 0L, redoLSN, entries);
            }
        };
    }

    public long lsn() {
        return lsn;
    }

    public long prevLSN() {
        return prevLSN;
    }

    public long txnId() {
        return txnId;
    }

    public LogRecordType type() {
        return type;
    }

    public int pageId() {
        return pageId;
    }

    public int offset() {
        return offset;
    }

    public byte[] beforeImage() {
        return beforeImage.clone();
    }

    public byte[] afterImage() {
        return afterImage.clone();
    }

    public int prevPageCount() {
        return prevPageCount;
    }

    public long undoNextLSN() {
        return undoNextLSN;
    }

    public long redoLSN() {
        return redoLSN;
    }

    public List<ActiveTxnEntry> activeTransactions() {
        return activeTransactions;
    }

    private static boolean isValidPriorLSN(long prevLSN, long lsn) {
        return prevLSN >= LogSequenceNumber.INITIAL_LSN && prevLSN < lsn;
    }

    private static void requirePositiveTxnId(long txnId) {
        if (txnId < 1L) {
            throw new IllegalArgumentException("txnId must be >= 1, got " + txnId);
        }
    }

    private static void validateContinuationHeaderArgs(long lsn, long prevLSN, long txnId) {
        LogSequenceNumber.requireValid(lsn, "lsn");
        requirePositiveTxnId(txnId);
        if (!isValidPriorLSN(prevLSN, lsn)) {
            throw new IllegalArgumentException(
                    "prevLSN (" + prevLSN + ") must be in [" + LogSequenceNumber.INITIAL_LSN + ", " + lsn + ")"
            );
        }
    }

    private static void validatePageSpan(int offset, int beforeLen, int afterLen) {
        if (offset < 0 || offset >= Constants.PAGE_SIZE) {
            throw new IllegalArgumentException("offset must be in [0, 4096), got " + offset);
        }
        if (beforeLen < 0 || beforeLen > Constants.PAGE_SIZE) {
            throw new IllegalArgumentException("beforeLen must be in [0, 4096], got " + beforeLen);
        }
        if (afterLen < 0 || afterLen > Constants.PAGE_SIZE) {
            throw new IllegalArgumentException("afterLen must be in [0, 4096], got " + afterLen);
        }
        if (offset + beforeLen > Constants.PAGE_SIZE || offset + afterLen > Constants.PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "Page span out of bounds: offset=" + offset + ", beforeLen=" + beforeLen + ", afterLen=" + afterLen
            );
        }
        if (beforeLen + afterLen < 1) {
            throw new IllegalArgumentException("PAGE_WRITE requires non-empty before or after slice");
        }
    }
}
