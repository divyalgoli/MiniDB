package com.minidb.storage;

import com.minidb.common.Constants;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Represents a single fixed-size (4096-byte) in-memory frame managed by {@link BufferPoolManager}.
 *
 * <p><strong>Lifecycle contract:</strong> A {@code Page} reference borrowed from
 * {@link BufferPoolManager#fetchPage(int)} or {@link BufferPoolManager#newPage()} is valid
 * only while the caller holds an active pin ({@code pinCount >= 1}). Once the caller
 * releases its pin via {@link BufferPoolManager#unpinPage(int, boolean)}, it must not
 * read, write, or latch the {@code Page} reference because the frame may be evicted and
 * reassigned to another page at any time.
 *
 * <p><strong>Locking contract:</strong> Callers must acquire {@link #lockRead()} before
 * reading page bytes or {@link #lockWrite()} before mutating page bytes, and must call
 * {@link #markDirty()} while holding the write lock before calling {@link #unlockWrite()}.
 * Never invoke {@link BufferPoolManager} methods while holding a {@code Page} latch.
 */
public final class Page {

    private final byte[] data = new byte[Constants.PAGE_SIZE];
    private final ReentrantReadWriteLock latch = new ReentrantReadWriteLock();

    private int pageId = Constants.INVALID_PAGE_ID;
    private int pinCount = 0;
    private volatile boolean dirty = false;
    private volatile long pageLSN = Constants.INVALID_LSN;

    /**
     * Creates an empty, unpinned buffer frame.
     */
    public Page() {
    }

    /**
     * Returns the disk page ID currently cached in this frame, or
     * {@link Constants#INVALID_PAGE_ID} if the frame is free.
     */
    public int getPageId() {
        return pageId;
    }

    /**
     * Returns the current pin count on this frame.
     */
    public int getPinCount() {
        return pinCount;
    }

    /**
     * Returns {@code true} if the in-memory bytes differ from disk.
     */
    public boolean isDirty() {
        return dirty;
    }

    /**
     * Returns the LSN of the newest log record applied to this frame since its page was loaded,
     * or {@link Constants#INVALID_LSN}. Held in memory only; it is not part of the page format.
     */
    public long getPageLSN() {
        return pageLSN;
    }

    /**
     * Advances {@code pageLSN} to {@code lsn}. A value lower than the current one is ignored,
     * so {@code pageLSN} never moves backward while the frame holds the same page.
     *
     * @throws IllegalStateException    if the current thread does not hold {@link #lockWrite()}
     * @throws IllegalArgumentException if {@code lsn} is not positive
     */
    public void setPageLSN(long lsn) {
        if (!latch.isWriteLockedByCurrentThread()) {
            throw new IllegalStateException("Caller must hold the page write lock before calling setPageLSN()");
        }
        if (lsn <= Constants.INVALID_LSN) {
            throw new IllegalArgumentException("lsn must be positive, got " + lsn);
        }
        if (lsn > this.pageLSN) {
            this.pageLSN = lsn;
        }
    }

    /**
     * Returns the backing 4096-byte array for this frame.
     * Callers must hold {@link #lockRead()} or {@link #lockWrite()} when accessing it.
     */
    public byte[] getData() {
        return data;
    }

    /**
     * Returns a fresh little-endian {@link ByteBuffer} view over this frame's data.
     * Callers must hold {@link #lockRead()} or {@link #lockWrite()} when accessing it.
     */
    public ByteBuffer asByteBuffer() {
        return ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * Marks this page dirty while the current thread holds the page write lock.
     *
     * @throws IllegalStateException if the current thread does not hold {@link #lockWrite()}
     */
    public void markDirty() {
        if (!latch.isWriteLockedByCurrentThread()) {
            throw new IllegalStateException("Caller must hold the page write lock before calling markDirty()");
        }
        this.dirty = true;
    }

    /**
     * Acquires the shared read latch on this page.
     */
    public void lockRead() {
        latch.readLock().lock();
    }

    /**
     * Releases the shared read latch on this page.
     */
    public void unlockRead() {
        latch.readLock().unlock();
    }

    /**
     * Acquires the exclusive write latch on this page.
     */
    public void lockWrite() {
        latch.writeLock().lock();
    }

    /**
     * Releases the exclusive write latch on this page.
     */
    public void unlockWrite() {
        latch.writeLock().unlock();
    }

    void reset() {
        this.pageId = Constants.INVALID_PAGE_ID;
        this.pinCount = 0;
        this.dirty = false;
        resetPageLSN();
        Arrays.fill(this.data, (byte) 0);
    }

    void resetPageLSN() {
        this.pageLSN = Constants.INVALID_LSN;
    }

    void setPageId(int pageId) {
        this.pageId = pageId;
    }

    void setPinCount(int pinCount) {
        this.pinCount = pinCount;
    }

    void incrementPinCount() {
        this.pinCount++;
    }

    void decrementPinCount() {
        this.pinCount--;
    }

    void setDirty(boolean dirty) {
        this.dirty = dirty;
    }

    void clearDirty() {
        this.dirty = false;
    }
}
