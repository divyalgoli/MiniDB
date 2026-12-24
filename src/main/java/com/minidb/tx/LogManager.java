package com.minidb.tx;

import com.minidb.storage.WalLogController;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages durable Write-Ahead Log creation, dual-header maintenance, sequential startup scanning
 * and torn-tail repair, serialized record appends, random-access reads, and {@code force(true)}.
 *
 * <p>A failed {@code force} leaves durability unknown, and a later successful one would not prove
 * that the earlier bytes reached disk. Any such failure therefore makes this instance unusable.
 */
public final class LogManager implements WalLogController, AutoCloseable {

    interface WalChannel extends AutoCloseable {
        long size() throws IOException;

        int read(ByteBuffer dst, long position) throws IOException;

        int write(ByteBuffer src, long position) throws IOException;

        void truncate(long size) throws IOException;

        void force(boolean metaData) throws IOException;

        @Override
        void close() throws IOException;
    }

    interface WalFileOps {
        WalChannel openChannel(Path path, boolean createNew) throws IOException;

        void atomicMove(Path source, Path target, boolean replaceExisting) throws IOException;

        void syncDirectory(Path directory) throws IOException;
    }

    private static final int MAX_ZERO_BYTE_READS = 8;

    private final Path walPath;
    private final WalChannel channel;
    private final ReentrantLock logLock = new ReentrantLock();

    private WalHeader activeHeader;
    private int activeSlot;
    private long cleanTailFilePos;
    private long nextLSN;
    private volatile long flushedLSN;
    private volatile boolean unusable;
    private volatile boolean closed;

    private LogManager(
            Path walPath,
            WalChannel channel,
            WalHeader activeHeader,
            int activeSlot,
            long cleanTailFilePos,
            long nextLSN
    ) {
        this.walPath = Objects.requireNonNull(walPath, "walPath must not be null");
        this.channel = Objects.requireNonNull(channel, "channel must not be null");
        this.activeHeader = Objects.requireNonNull(activeHeader, "activeHeader must not be null");
        this.activeSlot = activeSlot;
        this.cleanTailFilePos = cleanTailFilePos;
        this.nextLSN = nextLSN;
        this.flushedLSN = nextLSN;
        this.unusable = false;
        this.closed = false;
    }

    public static Path walPathForDatabase(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath must not be null");
        return dbPath.resolveSibling(dbPath.getFileName() + ".wal");
    }

    public static LogManager open(Path walPath) throws IOException {
        return open(walPath, NioWalFileOps.INSTANCE);
    }

    static LogManager open(Path walPath, WalFileOps fileOps) throws IOException {
        Objects.requireNonNull(walPath, "walPath must not be null");
        Objects.requireNonNull(fileOps, "fileOps must not be null");

        Path parent = walPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        Path initPath = tempPathFor(walPath, ".init");
        Path compactPath = tempPathFor(walPath, ".compact");

        if (!Files.exists(walPath)) {
            if (Files.exists(compactPath)) {
                throw new IOException(
                        "Refusing to create new WAL while orphaned compaction file exists: " + compactPath
                );
            }
            Files.deleteIfExists(initPath);
            createInitialWalAtomically(walPath, initPath, fileOps);
        }

        WalChannel channel = fileOps.openChannel(walPath, false);
        try {
            long fileSize = channel.size();
            if (fileSize < LogSequenceNumber.WAL_HEADER_REGION_SIZE) {
                throw new IOException(
                        "Corrupted WAL file: size " + fileSize + " < minimum header region size ("
                                + LogSequenceNumber.WAL_HEADER_REGION_SIZE + ")"
                );
            }

            byte[] slot0 = readExact(channel, LogSequenceNumber.HEADER_SLOT_0_OFFSET, LogSequenceNumber.HEADER_SLOT_SIZE);
            byte[] slot1 = readExact(channel, LogSequenceNumber.HEADER_SLOT_1_OFFSET, LogSequenceNumber.HEADER_SLOT_SIZE);

            WalHeader.Selection selection = WalHeader.selectActiveWithSlot(slot0, slot1);
            WalHeader header = selection.header();

            long filePos = LogSequenceNumber.WAL_HEADER_REGION_SIZE;
            long expectedLSN = header.firstLSN();
            long pendingTruncatePos = -1L;
            LogRecord matchedCheckpoint = null;

            while (filePos < fileSize) {
                long remaining = fileSize - filePos;
                if (remaining < LogRecord.RECORD_HEADER_SIZE) {
                    if (remaining >= 4) {
                        byte[] lenBytes = readExact(channel, filePos, 4);
                        int partialLen = ByteBuffer.wrap(lenBytes).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt(0);
                        if (partialLen == 0) {
                            throw new IOException("Corrupted WAL at offset " + filePos + ": zero totalLength");
                        }
                        if (partialLen < LogRecord.MIN_WAL_RECORD_SIZE
                                || partialLen > LogRecord.MAX_WAL_RECORD_SIZE) {
                            throw new IOException(
                                    "Corrupted WAL partial header at offset " + filePos
                                            + ": invalid totalLength=" + partialLen
                            );
                        }
                    }
                    pendingTruncatePos = filePos;
                    break;
                }

                byte[] headerBytes = readExact(channel, filePos, LogRecord.RECORD_HEADER_SIZE);
                int totalLen = LogRecord.validateHeader(headerBytes, expectedLSN, header.firstLSN());
                if (remaining < totalLen) {
                    pendingTruncatePos = filePos;
                    break;
                }

                byte[] recordBytes = readExact(channel, filePos, totalLen);
                LogRecord decoded = LogRecord.decode(recordBytes, expectedLSN, header.firstLSN());
                if (header.checkpointLSN() != 0L && decoded.lsn() == header.checkpointLSN()) {
                    matchedCheckpoint = decoded;
                }

                filePos += totalLen;
                try {
                    expectedLSN = Math.addExact(expectedLSN, (long) totalLen);
                } catch (ArithmeticException ex) {
                    throw new IOException(
                            "Corrupted WAL: record end LSN overflows signed long at LSN " + expectedLSN,
                            ex
                    );
                }
            }

            if (header.checkpointLSN() != 0L) {
                if (matchedCheckpoint == null) {
                    throw new IOException(
                            "Corrupted WAL header: checkpointLSN " + header.checkpointLSN()
                                    + " does not reference a valid complete record in ["
                                    + header.firstLSN() + ", " + expectedLSN + ")"
                    );
                }
                if (matchedCheckpoint.type() != LogRecordType.CHECKPOINT_END) {
                    throw new IOException(
                            "Corrupted WAL header: checkpointLSN " + header.checkpointLSN()
                                    + " points to " + matchedCheckpoint.type() + " instead of CHECKPOINT_END"
                    );
                }
                long expectedRedo;
                try {
                    expectedRedo = Math.addExact(header.checkpointLSN(), (long) matchedCheckpoint.totalLength());
                } catch (ArithmeticException ex) {
                    throw new IOException("Corrupted CHECKPOINT_END redoLSN overflows signed long", ex);
                }
                if (matchedCheckpoint.redoLSN() != expectedRedo) {
                    throw new IOException(
                            "Corrupted CHECKPOINT_END redoLSN " + matchedCheckpoint.redoLSN()
                                    + " != expected " + expectedRedo
                    );
                }
            }

            // A validated primary .wal always takes precedence over stale temp files.
            Files.deleteIfExists(initPath);
            Files.deleteIfExists(compactPath);

            if (pendingTruncatePos >= 0L) {
                channel.truncate(pendingTruncatePos);
            }
            // Records read back from the file may only be in the OS cache: force them (and any
            // tail repair) before the constructor reports them as flushed.
            channel.force(true);

            return new LogManager(walPath, channel, header, selection.activeSlot(), filePos, expectedLSN);
        } catch (IOException | RuntimeException | Error ex) {
            try {
                channel.close();
            } catch (IOException | RuntimeException closeEx) {
                ex.addSuppressed(closeEx);
            }
            throw ex;
        }
    }

    private static void createInitialWalAtomically(Path walPath, Path initPath, WalFileOps fileOps) throws IOException {
        WalChannel initChan = fileOps.openChannel(initPath, true);
        boolean moved = false;
        try {
            WalHeader initialHeader = WalHeader.create(1L, LogSequenceNumber.INITIAL_LSN, 0L);
            byte[] headerRegion = new byte[(int) LogSequenceNumber.WAL_HEADER_REGION_SIZE];
            System.arraycopy(initialHeader.encodeSlotBytes(), 0, headerRegion, 0, LogSequenceNumber.HEADER_SLOT_SIZE);
            writeFully(initChan, headerRegion, 0L);
            initChan.force(true);
            initChan.close();
            fileOps.atomicMove(initPath, walPath, false);
            moved = true;
            if (walPath.getParent() != null) {
                fileOps.syncDirectory(walPath.getParent());
            }
        } catch (IOException | RuntimeException | Error ex) {
            try {
                initChan.close();
            } catch (IOException | RuntimeException closeEx) {
                ex.addSuppressed(closeEx);
            }
            if (!moved) {
                try {
                    Files.deleteIfExists(initPath);
                } catch (IOException deleteEx) {
                    ex.addSuppressed(deleteEx);
                }
            }
            throw ex;
        }
    }

    public long appendBegin(long txnId) throws IOException {
        return appendInternal(lsn -> LogRecord.begin(lsn, txnId));
    }

    public long appendCommit(long txnId, long prevLSN) throws IOException {
        return appendInternal(lsn -> LogRecord.commit(lsn, prevLSN, txnId));
    }

    public long appendAbort(long txnId, long prevLSN) throws IOException {
        return appendInternal(lsn -> LogRecord.abort(lsn, prevLSN, txnId));
    }

    public long appendTxEnd(long txnId, long prevLSN) throws IOException {
        return appendInternal(lsn -> LogRecord.txEnd(lsn, prevLSN, txnId));
    }

    public long appendPageAllocate(long txnId, long prevLSN, int newPageId, int prevPageCount) throws IOException {
        return appendInternal(lsn -> LogRecord.pageAllocate(lsn, prevLSN, txnId, newPageId, prevPageCount));
    }

    public long appendPageWrite(
            long txnId,
            long prevLSN,
            int pageId,
            int offset,
            byte[] beforeSlice,
            byte[] afterSlice
    ) throws IOException {
        return appendInternal(lsn -> LogRecord.pageWrite(lsn, prevLSN, txnId, pageId, offset, beforeSlice, afterSlice));
    }

    public long appendClrPageWrite(
            long txnId,
            long prevLSN,
            long undoNextLSN,
            int pageId,
            int offset,
            byte[] afterSlice
    ) throws IOException {
        return appendInternal(lsn ->
                LogRecord.clrPageWrite(lsn, prevLSN, txnId, undoNextLSN, pageId, offset, afterSlice));
    }

    public long appendClrPageAllocate(long txnId, long prevLSN, long undoNextLSN) throws IOException {
        return appendInternal(lsn -> LogRecord.clrPageAllocate(lsn, prevLSN, txnId, undoNextLSN));
    }

    public long appendCheckpointEnd(List<LogRecord.ActiveTxnEntry> activeTransactions) throws IOException {
        Objects.requireNonNull(activeTransactions, "activeTransactions must not be null");
        int totalLen = LogRecord.checkpointEndTotalLength(activeTransactions.size());
        return appendInternal(lsn -> {
            long redoLSN;
            try {
                redoLSN = Math.addExact(lsn, (long) totalLen);
            } catch (ArithmeticException ex) {
                throw new IOException(
                        "WAL append would overflow signed long redoLSN at nextLSN=" + lsn
                                + ", length=" + totalLen,
                        ex
                );
            }
            return LogRecord.checkpointEnd(lsn, redoLSN, activeTransactions);
        });
    }

    @FunctionalInterface
    private interface RecordBuilder {
        LogRecord build(long lsn) throws IOException;
    }

    private long appendInternal(RecordBuilder builder) throws IOException {
        logLock.lock();
        try {
            ensureOperational();
            long lsn = nextLSN;
            LogRecord record = builder.build(lsn);
            byte[] encoded = record.encode();

            long nextCleanTail;
            long prospectiveNextLSN;
            try {
                nextCleanTail = Math.addExact(cleanTailFilePos, (long) encoded.length);
                prospectiveNextLSN = Math.addExact(nextLSN, (long) encoded.length);
            } catch (ArithmeticException ex) {
                throw new IOException(
                        "WAL append would overflow signed long LSN or file offset at nextLSN=" + nextLSN
                                + ", length=" + encoded.length,
                        ex
                );
            }

            try {
                writeOperational(encoded, cleanTailFilePos);
            } catch (IOException writeEx) {
                try {
                    channel.truncate(cleanTailFilePos);
                    channel.force(true);
                } catch (IOException | RuntimeException cleanupEx) {
                    this.unusable = true;
                    writeEx.addSuppressed(cleanupEx);
                } catch (Error cleanupError) {
                    this.unusable = true;
                    cleanupError.addSuppressed(writeEx);
                    throw cleanupError;
                }
                throw writeEx;
            }

            cleanTailFilePos = nextCleanTail;
            nextLSN = prospectiveNextLSN;
            return lsn;
        } finally {
            logLock.unlock();
        }
    }

    /**
     * Updates the inactive dual header slot and forces the WAL before activating it in memory.
     */
    public void updateHeader(long newFirstLSN, long newCheckpointLSN) throws IOException {
        logLock.lock();
        try {
            ensureOperational();
            if (activeHeader.generation() == Long.MAX_VALUE) {
                throw new IllegalStateException("WAL header generation exhausted");
            }
            long nextGen = activeHeader.generation() + 1L;
            WalHeader updated = WalHeader.create(nextGen, newFirstLSN, newCheckpointLSN);
            int targetSlot = activeSlot == 0 ? 1 : 0;
            long targetOffset = targetSlot == 0
                    ? LogSequenceNumber.HEADER_SLOT_0_OFFSET
                    : LogSequenceNumber.HEADER_SLOT_1_OFFSET;

            byte[] slotBytes = updated.encodeSlotBytes();
            writeOperational(slotBytes, targetOffset);
            forceOrFailStop();

            this.activeSlot = targetSlot;
            this.activeHeader = updated;
        } finally {
            logLock.unlock();
        }
    }

    /**
     * Reads and validates the single record stored at {@code lsn}.
     */
    public LogRecord readRecord(long lsn) throws IOException {
        logLock.lock();
        try {
            ensureOperational();
            if (lsn < activeHeader.firstLSN() || lsn >= nextLSN) {
                throw new IllegalArgumentException(
                        "lsn (" + lsn + ") out of active WAL range [" + activeHeader.firstLSN() + ", " + nextLSN + ")"
                );
            }
            long filePos = LogSequenceNumber.fileOffsetFor(lsn, activeHeader.firstLSN());
            long remaining = cleanTailFilePos - filePos;
            if (remaining < LogRecord.RECORD_HEADER_SIZE) {
                throw new IOException("Truncated WAL record header at LSN " + lsn);
            }
            byte[] headerBytes = readExact(channel, filePos, LogRecord.RECORD_HEADER_SIZE);
            int totalLen = LogRecord.validateHeader(headerBytes, lsn, activeHeader.firstLSN());
            if (remaining < totalLen) {
                throw new IOException("Truncated WAL record payload at LSN " + lsn);
            }
            byte[] recordBytes = readExact(channel, filePos, totalLen);
            return LogRecord.decode(recordBytes, lsn, activeHeader.firstLSN());
        } catch (ClosedChannelException ex) {
            this.unusable = true;
            throw ex;
        } finally {
            logLock.unlock();
        }
    }

    /**
     * Reads and validates all records starting from {@code startLSN} up to the current clean tail.
     */
    public List<LogRecord> readRecordsFrom(long startLSN) throws IOException {
        logLock.lock();
        try {
            ensureOperational();
            if (startLSN < activeHeader.firstLSN() || startLSN > nextLSN) {
                throw new IllegalArgumentException(
                        "startLSN (" + startLSN + ") out of active WAL range [" + activeHeader.firstLSN() + ", " + nextLSN + "]"
                );
            }
            List<LogRecord> records = new ArrayList<>();
            long cursor = startLSN;
            while (cursor < nextLSN) {
                LogRecord rec = readRecord(cursor);
                records.add(rec);
                cursor = Math.addExact(cursor, (long) rec.totalLength());
            }
            return records;
        } finally {
            logLock.unlock();
        }
    }

    /**
     * Forces the WAL stream so that {@code targetLSN} (whether a record's start LSN or {@code nextLSN})
     * is durably on disk.
     */
    @Override
    public void flushTo(long targetLSN) throws IOException {
        if (targetLSN == LogSequenceNumber.INVALID_LSN) {
            ensureOperational();
            return;
        }
        LogSequenceNumber.requireValid(targetLSN, "targetLSN");

        logLock.lock();
        try {
            ensureOperational();
            if (targetLSN > nextLSN) {
                throw new IllegalArgumentException(
                        "Cannot flush targetLSN (" + targetLSN + ") beyond nextLSN (" + nextLSN + ")"
                );
            }
            boolean alreadyDurable = (targetLSN == nextLSN)
                    ? flushedLSN >= nextLSN
                    : flushedLSN > targetLSN;
            if (!alreadyDurable) {
                forceOrFailStop();
                flushedLSN = nextLSN;
            }
        } finally {
            logLock.unlock();
        }
    }

    public Path getWalPath() {
        return walPath;
    }

    public long getFirstLSN() {
        logLock.lock();
        try {
            return activeHeader.firstLSN();
        } finally {
            logLock.unlock();
        }
    }

    public long getCheckpointLSN() {
        logLock.lock();
        try {
            return activeHeader.checkpointLSN();
        } finally {
            logLock.unlock();
        }
    }

    public long getHeaderGeneration() {
        logLock.lock();
        try {
            return activeHeader.generation();
        } finally {
            logLock.unlock();
        }
    }

    public int getActiveHeaderSlot() {
        logLock.lock();
        try {
            return activeSlot;
        } finally {
            logLock.unlock();
        }
    }

    public long getNextLSN() {
        logLock.lock();
        try {
            return nextLSN;
        } finally {
            logLock.unlock();
        }
    }

    public long getFlushedLSN() {
        return flushedLSN;
    }

    public long getCleanTailFilePos() {
        logLock.lock();
        try {
            return cleanTailFilePos;
        } finally {
            logLock.unlock();
        }
    }

    @Override
    public boolean isUnusable() {
        return unusable;
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() throws IOException {
        logLock.lock();
        try {
            if (closed) {
                return;
            }
            if (!unusable && flushedLSN < nextLSN) {
                try {
                    forceOrFailStop();
                } catch (IOException | RuntimeException | Error forceEx) {
                    // Release the channel, then report the force failure.
                    closed = true;
                    try {
                        channel.close();
                    } catch (IOException | RuntimeException closeEx) {
                        forceEx.addSuppressed(closeEx);
                    }
                    throw forceEx;
                }
                flushedLSN = nextLSN;
            }
            channel.close();
            closed = true;
        } finally {
            logLock.unlock();
        }
    }

    /**
     * Writes to the open log. An unchecked failure from the channel leaves the on-disk outcome
     * unknown, so it makes this instance unusable. An {@code IOException} is left to the caller.
     */
    private void writeOperational(byte[] bytes, long offset) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        long pos = offset;
        while (buf.hasRemaining()) {
            int written;
            try {
                written = channel.write(buf, pos);
            } catch (ClosedChannelException ex) {
                this.unusable = true;
                throw ex;
            } catch (RuntimeException | Error ex) {
                this.unusable = true;
                throw ex;
            }
            if (written <= 0) {
                throw new IOException("Failed to write WAL bytes at offset " + pos);
            }
            pos += written;
        }
    }

    private void forceOrFailStop() throws IOException {
        try {
            channel.force(true);
        } catch (IOException | RuntimeException | Error ex) {
            this.unusable = true;
            throw ex;
        }
    }

    private void ensureOperational() {
        if (closed) {
            throw new IllegalStateException("LogManager is closed");
        }
        if (unusable) {
            throw new IllegalStateException("LogManager is in an unusable fail-stop state");
        }
    }

    private static Path tempPathFor(Path walPath, String suffix) {
        return walPath.resolveSibling(walPath.getFileName() + suffix);
    }

    private static void writeFully(WalChannel channel, byte[] bytes, long offset) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        long pos = offset;
        while (buf.hasRemaining()) {
            int written = channel.write(buf, pos);
            if (written <= 0) {
                throw new IOException("Failed to write WAL bytes at offset " + pos);
            }
            pos += written;
        }
    }

    private static byte[] readExact(WalChannel channel, long offset, int length) throws IOException {
        byte[] bytes = new byte[length];
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        long pos = offset;
        int zeroReads = 0;
        while (buf.hasRemaining()) {
            int read = channel.read(buf, pos);
            if (read < 0) {
                throw new IOException("Unexpected EOF reading WAL at offset " + pos);
            }
            if (read == 0) {
                if (++zeroReads > MAX_ZERO_BYTE_READS) {
                    throw new IOException(
                            "WAL channel returned 0 bytes repeatedly (" + zeroReads + " times) at offset " + pos
                    );
                }
                continue;
            }
            zeroReads = 0;
            pos += read;
        }
        return bytes;
    }

    private static final class NioWalFileOps implements WalFileOps {

        private static final NioWalFileOps INSTANCE = new NioWalFileOps();

        @Override
        public WalChannel openChannel(Path path, boolean createNew) throws IOException {
            FileChannel fc = createNew
                    ? FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)
                    : FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            return new NioWalChannel(fc);
        }

        @Override
        public void atomicMove(Path source, Path target, boolean replaceExisting) throws IOException {
            if (replaceExisting) {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        }

        @Override
        public void syncDirectory(Path directory) throws IOException {
            try (FileChannel dirChannel = FileChannel.open(directory, StandardOpenOption.READ)) {
                dirChannel.force(true);
            } catch (AccessDeniedException | UnsupportedOperationException ignored) {
                // Platforms such as Windows NTFS do not permit opening directories via FileChannel.
            }
        }
    }

    private static final class NioWalChannel implements WalChannel {
        private final FileChannel delegate;

        private NioWalChannel(FileChannel delegate) {
            this.delegate = delegate;
        }

        @Override
        public long size() throws IOException {
            return delegate.size();
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            return delegate.read(dst, position);
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            return delegate.write(src, position);
        }

        @Override
        public void truncate(long size) throws IOException {
            delegate.truncate(size);
        }

        @Override
        public void force(boolean metaData) throws IOException {
            delegate.force(metaData);
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
