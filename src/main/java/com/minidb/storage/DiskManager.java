package com.minidb.storage;

import com.minidb.common.Constants;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/**
 * Manages raw fixed-size (4096-byte) page allocation and positional I/O
 * against a single binary database file using {@link FileChannel} and {@link ByteBuffer}.
 */
public final class DiskManager implements AutoCloseable {

    private final Path dbPath;
    private final FileChannel channel;
    private int pageCount;
    private boolean closed;

    /**
     * Opens an existing database file or creates a new one at {@code dbPath}.
     *
     * @param dbPath path to the binary {@code .db} file
     * @throws IOException if the file cannot be opened or its size is not page-aligned
     */
    public DiskManager(Path dbPath) throws IOException {
        this.dbPath = Objects.requireNonNull(dbPath, "dbPath must not be null");
        Path parent = dbPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        FileChannel opened = FileChannel.open(
                dbPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        try {
            long fileSize = opened.size();
            if (fileSize % Constants.PAGE_SIZE != 0) {
                throw new IOException(
                        "Corrupted database file: size " + fileSize
                                + " is not a multiple of PAGE_SIZE (" + Constants.PAGE_SIZE + ")"
                );
            }
            long totalPages = fileSize / Constants.PAGE_SIZE;
            if (totalPages > Integer.MAX_VALUE) {
                throw new IOException("Database file exceeds maximum addressable page count: " + totalPages);
            }
            this.channel = opened;
            this.pageCount = (int) totalPages;
            this.closed = false;
        } catch (IOException | RuntimeException ex) {
            opened.close();
            throw ex;
        }
    }

    /**
     * Allocates the next sequential page and zero-initializes it on disk.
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
        writeFully(zeroPage, offset);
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
        readFully(buffer, pageOffset(pageId));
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
        writeFully(buffer, pageOffset(pageId));
    }

    /**
     * Forces any modified file data and metadata to the underlying storage device.
     *
     * @throws IOException if the force operation fails
     */
    public synchronized void flush() throws IOException {
        ensureOpen();
        channel.force(true);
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
     * Returns {@code true} if this {@code DiskManager} has been closed.
     */
    public synchronized boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            closed = true;
            channel.close();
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

    private void readFully(ByteBuffer buffer, long offset) throws IOException {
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
}
