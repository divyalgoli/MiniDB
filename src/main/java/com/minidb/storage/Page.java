package com.minidb.storage;

import com.minidb.common.Constants;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;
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

    private volatile byte[] data = new byte[Constants.PAGE_SIZE];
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
     * Returns the backing 4096-byte array of this page.
     *
     * <p>Access it only while holding {@link #lockRead()} or {@link #lockWrite()}. The reference
     * is valid only until the latch is released or {@link #installImage} replaces the image,
     * whichever comes first. Do not retain it; obtain it again after reacquiring the latch.
     */
    public byte[] getData() {
        return data;
    }

    /**
     * Returns a fresh little-endian {@link ByteBuffer} view over this page's current image.
     *
     * <p>Access it only while holding {@link #lockRead()} or {@link #lockWrite()}. The view is
     * valid only until the latch is released or {@link #installImage} replaces the image,
     * whichever comes first. Do not retain it; obtain it again after reacquiring the latch.
     */
    public ByteBuffer asByteBuffer() {
        return ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * Returns an independent copy of this page: its own 4096-byte array and the same page ID,
     * unpinned, clean, unlatched and without a {@code pageLSN}. The copy belongs to no buffer
     * pool and must never be passed to one.
     *
     * @throws IllegalStateException if the current thread does not hold {@link #lockWrite()}
     */
    public Page detachedCopy() {
        if (!latch.isWriteLockedByCurrentThread()) {
            throw new IllegalStateException("Caller must hold the page write lock before calling detachedCopy()");
        }
        Page copy = new Page();
        System.arraycopy(data, 0, copy.data, 0, Constants.PAGE_SIZE);
        copy.pageId = pageId;
        return copy;
    }

    /**
     * Replaces this page's image by reference, advances {@code pageLSN} and marks the page dirty.
     * Every check runs before any field changes, and no bytes are copied.
     *
     * <p>The caller transfers exclusive ownership of {@code image} and must not read, write or
     * retain it afterwards. Only direct aliasing of the current array can be detected.
     *
     * @throws IllegalStateException    if the current thread does not hold {@link #lockWrite()}
     * @throws NullPointerException     if {@code image} is null
     * @throws IllegalArgumentException if {@code image} is not 4096 bytes, is the current array,
     *                                  or {@code lsn} is not positive and above {@code pageLSN}
     */
    public void installImage(byte[] image, long lsn) {
        if (!latch.isWriteLockedByCurrentThread()) {
            throw new IllegalStateException("Caller must hold the page write lock before calling installImage()");
        }
        Objects.requireNonNull(image, "image must not be null");
        if (image.length != Constants.PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "image must be " + Constants.PAGE_SIZE + " bytes, got " + image.length);
        }
        if (image == data) {
            throw new IllegalArgumentException("image must not be the current backing array");
        }
        if (lsn <= Constants.INVALID_LSN || lsn <= pageLSN) {
            throw new IllegalArgumentException("lsn must be positive and above pageLSN " + pageLSN + ", got " + lsn);
        }
        this.data = image;
        this.pageLSN = lsn;
        this.dirty = true;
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
