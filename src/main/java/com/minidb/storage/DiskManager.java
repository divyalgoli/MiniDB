package com.minidb.storage;

import com.minidb.common.Constants;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/**
 * Manages raw fixed-size (4096-byte) page allocation and positional I/O
 * against a single binary database file using {@link FileChannel} and {@link ByteBuffer}.
 *
 * <p><strong>Exclusive access:</strong> an instance holds a lock on {@code <database>.lock} from
 * before the database is inspected until {@link #close()}. A second open of the same database, in
 * this or another process, fails. The lock only restrains cooperating openers, and hard-linked
 * database paths are not supported.
 *
 * <p><strong>Lost channel:</strong> if the file channel is closed underneath this instance (for
 * example by a thread interrupt during I/O), it is permanently unavailable and {@link #isClosed()}
 * returns {@code true}; {@link #close()} must still be called to release the lock. This stops disk
 * I/O only: a {@link BufferPoolManager} can still serve and modify pages it has cached.
 */
public final class DiskManager implements AutoCloseable {

    /** The database file operations in use, so that tests can inject failures. */
    interface PageChannel {
        long size() throws IOException;

        int read(ByteBuffer dst, long position) throws IOException;

        int write(ByteBuffer src, long position) throws IOException;

        void truncate(long size) throws IOException;

        void force(boolean metaData) throws IOException;

        void close() throws IOException;
    }

    @FunctionalInterface
    interface ChannelOpener {
        PageChannel open(Path path) throws IOException;
    }

    private final Path dbPath;
    private final PageChannel channel;
    private final DatabaseFileLock fileLock;
    private int pageCount;
    private volatile boolean closed;
    private volatile boolean channelLost;

    /**
     * Opens an existing database file or creates a new one at {@code dbPath}.
     *
     * <p>A file ending in an incomplete page whose bytes are all zero, as an interrupted
     * allocation leaves it, is truncated to the previous page boundary and forced. This is a
     * conservative heuristic; it cannot prove where the bytes came from. An incomplete page with
     * any other content is rejected and the file is not modified. Complete pages are never
     * removed or rewritten.
     *
     * @param dbPath path to the binary {@code .db} file
     * @throws IOException if the database is already open, cannot be opened, has a non-zero
     *                     incomplete page, or its repair fails
     */
    public DiskManager(Path dbPath) throws IOException {
        this(dbPath, DiskManager::openFile, DatabaseFileLock::openSidecar);
    }

    DiskManager(Path dbPath, ChannelOpener channelOpener, DatabaseFileLock.Opener lockOpener)
            throws IOException {
        this.dbPath = Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path parent = dbPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        try {
            Files.createFile(dbPath);
        } catch (FileAlreadyExistsException existing) {
            // Opening an existing database.
        }
        // The real path, so that relative spellings and symlinks share one lock.
        Path realPath = dbPath.toRealPath();

        DatabaseFileLock acquired = DatabaseFileLock.acquire(realPath, lockOpener);
        PageChannel opened = null;
        try {
            opened = channelOpener.open(realPath);
            this.pageCount = repairAndCountPages(opened);
        } catch (Throwable failure) {
            if (opened != null) {
                try {
                    opened.close();
                } catch (Throwable closeFailure) {
                    DatabaseFileLock.combine(failure, closeFailure);
                }
            }
            acquired.release(failure);
            throw failure;
        }
        this.channel = opened;
        this.fileLock = acquired;
    }

    private static int repairAndCountPages(PageChannel channel) throws IOException {
        long fileSize = channel.size();
        long tail = fileSize % Constants.PAGE_SIZE;
        long boundary = fileSize - tail;
        long totalPages = boundary / Constants.PAGE_SIZE;
        if (totalPages > Integer.MAX_VALUE) {
            throw new IOException("Database file exceeds maximum addressable page count: " + totalPages);
        }
        if (tail != 0) {
            ByteBuffer incomplete = ByteBuffer.allocate((int) tail);
            readFully(channel, incomplete, boundary);
            for (byte b : incomplete.array()) {
                if (b != 0) {
                    throw new IOException(
                            "Corrupted database file: size " + fileSize + " is not a multiple of PAGE_SIZE ("
                                    + Constants.PAGE_SIZE + ") and the incomplete page is not all zeros"
                    );
                }
            }
            channel.truncate(boundary);
            channel.force(true);
            long repaired = channel.size();
            if (repaired != boundary) {
                throw new IOException("Database file repair failed: size is " + repaired + ", not " + boundary);
            }
        }
        return (int) totalPages;
    }

    /**
     * Allocates the next sequential page and zero-initializes it on disk.
     *
     * <p>The page ID is returned, and the page count advanced, only after the whole zero page has
     * been written. After a failed write no ID is published; a later call, or a reopen, retries
     * the same candidate. Allocation does not force the file.
     *
     * @return the zero-based identifier of the newly allocated page
     * @throws IOException if extending the file fails
     */
    public synchronized int allocatePage() throws IOException {
        ensureOpen();
        if (pageCount == Integer.MAX_VALUE) {
            throw new IOException("Maximum page count reached");
        }

        int newPageId = pageCount;
        long offset = pageOffset(newPageId);
        // Zero-fill immediately so file size and pageCount stay consistent across reopens.
        ByteBuffer zeroPage = ByteBuffer.allocate(Constants.PAGE_SIZE);
        try {
            writeFully(zeroPage, offset);
        } catch (ClosedChannelException ex) {
            channelLost = true;
            throw ex;
        }
        pageCount++;
        return newPageId;
    }

    /**
     * Reads an allocated page into {@code pageData}.
     *
     * @param pageId   zero-based page identifier in {@code [0, getPageCount())}
     * @param pageData destination buffer of length {@link Constants#PAGE_SIZE}
     * @throws IOException if an I/O error or unexpected EOF occurs
     */
    public synchronized void readPage(int pageId, byte[] pageData) throws IOException {
        ensureOpen();
        validatePageId(pageId);
        validatePageBuffer(pageData);

        ByteBuffer buffer = ByteBuffer.wrap(pageData);
        try {
            readFully(channel, buffer, pageOffset(pageId));
        } catch (ClosedChannelException ex) {
            channelLost = true;
            throw ex;
        }
    }

    /**
     * Writes {@code pageData} to an allocated page on disk.
     *
     * @param pageId   zero-based page identifier in {@code [0, getPageCount())}
     * @param pageData source buffer of length {@link Constants#PAGE_SIZE}
     * @throws IOException if an I/O error occurs
     */
    public synchronized void writePage(int pageId, byte[] pageData) throws IOException {
        ensureOpen();
        validatePageId(pageId);
        validatePageBuffer(pageData);

        ByteBuffer buffer = ByteBuffer.wrap(pageData);
        try {
            writeFully(buffer, pageOffset(pageId));
        } catch (ClosedChannelException ex) {
            channelLost = true;
            throw ex;
        }
    }

    /**
     * Forces any modified file data and metadata to the underlying storage device.
     *
     * @throws IOException if the force operation fails
     */
    public synchronized void flush() throws IOException {
        ensureOpen();
        try {
            channel.force(true);
        } catch (ClosedChannelException ex) {
            channelLost = true;
            throw ex;
        }
    }

    /**
     * Returns the number of allocated pages in the database file.
     */
    public synchronized int getPageCount() {
        return pageCount;
    }

    /**
     * Returns the path to the backing database file.
     */
    public Path getDbPath() {
        return dbPath;
    }

    /**
     * Returns {@code true} if this {@code DiskManager} has been closed or has lost its file
     * channel. Safe to call from any thread without waiting for I/O in progress.
     */
    public boolean isClosed() {
        return closed || channelLost;
    }

    /** Closes the database file, then releases the database lock. Both are always attempted. */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        Throwable failure = null;
        try {
            channel.close();
        } catch (Throwable t) {
            failure = t;
        }
        failure = fileLock.release(failure);
        if (failure instanceof IOException io) {
            throw io;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }

    private void writeFully(ByteBuffer buffer, long offset) throws IOException {
        long position = offset;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, position);
            if (written <= 0) {
                throw new IOException("Failed to write page bytes at offset " + position);
            }
            position += written;
        }
    }

    private static void readFully(PageChannel channel, ByteBuffer buffer, long offset) throws IOException {
        long position = offset;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position);
            if (read < 0) {
                throw new IOException("Unexpected EOF while reading page at offset " + position);
            }
            position += read;
        }
    }

    private long pageOffset(int pageId) {
        return (long) pageId * Constants.PAGE_SIZE;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("DiskManager is closed");
        }
        if (channelLost) {
            throw new IllegalStateException("DiskManager is unavailable: its file channel was closed");
        }
    }

    private void validatePageId(int pageId) {
        if (pageId < 0 || pageId >= pageCount) {
            throw new IllegalArgumentException(
                    "Invalid pageId " + pageId + "; allocated page count is " + pageCount
            );
        }
    }

    private void validatePageBuffer(byte[] pageData) {
        if (pageData == null || pageData.length != Constants.PAGE_SIZE) {
            int actual = pageData == null ? -1 : pageData.length;
            throw new IllegalArgumentException(
                    "pageData must be non-null with length " + Constants.PAGE_SIZE + ", got " + actual
            );
        }
    }

    private static PageChannel openFile(Path path) throws IOException {
        FileChannel file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        return new PageChannel() {
            @Override
            public long size() throws IOException {
                return file.size();
            }

            @Override
            public int read(ByteBuffer dst, long position) throws IOException {
                return file.read(dst, position);
            }

            @Override
            public int write(ByteBuffer src, long position) throws IOException {
                return file.write(src, position);
            }

            @Override
            public void truncate(long size) throws IOException {
                file.truncate(size);
            }

            @Override
            public void force(boolean metaData) throws IOException {
                file.force(metaData);
            }

            @Override
            public void close() throws IOException {
                file.close();
            }
        };
    }
}
