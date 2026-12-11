package com.minidb.storage;

import com.minidb.common.Constants;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Fixed-capacity in-memory page cache sitting over {@link DiskManager}.
 *
 * <p><strong>Lock ordering:</strong> Always acquire {@code poolLock} before any {@link Page}
 * latch ({@code lockRead}/{@code lockWrite}), and {@link Page} latch before {@link DiskManager}
 * I/O. Callers must never invoke {@link BufferPoolManager} methods while holding a {@link Page}
 * latch.
 *
 * <p><strong>Page reference lifecycle:</strong> A {@link Page} returned by {@link #fetchPage(int)}
 * or {@link #newPage()} is valid only until the caller releases its pin via
 * {@link #unpinPage(int, boolean)}.
 *
 * <p><strong>Deletion scope:</strong> {@link #deletePage(int)} removes an unpinned page from the
 * buffer pool and discards any dirty cached data; on-disk page reclamation/truncation is deferred
 * to a later phase.
 */
public final class BufferPoolManager implements AutoCloseable {

    interface PageStore {
        int allocatePage() throws IOException;

        void readPage(int pageId, byte[] pageData) throws IOException;

        void writePage(int pageId, byte[] pageData) throws IOException;

        void flush() throws IOException;
    }

    private final PageStore pageStore;
    private final Page[] frames;
    private final Map<Integer, Integer> pageTable;
    private final Deque<Integer> freeList;
    private final LruReplacer replacer;
    private final ReentrantLock poolLock = new ReentrantLock();

    private boolean closed;

    /**
     * Creates a buffer pool with {@code poolSize} 4096-byte frames backed by {@code diskManager}.
     *
     * @param poolSize    number of in-memory frames (must be {@code > 0})
     * @param diskManager underlying disk page manager (caller retains close ownership)
     */
    public BufferPoolManager(int poolSize, DiskManager diskManager) {
        this(poolSize, diskManagerStore(Objects.requireNonNull(diskManager, "diskManager must not be null")));
    }

    BufferPoolManager(int poolSize, PageStore pageStore) {
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be > 0, got " + poolSize);
        }
        this.pageStore = Objects.requireNonNull(pageStore, "pageStore must not be null");
        this.frames = new Page[poolSize];
        this.pageTable = new HashMap<>(poolSize * 2);
        this.freeList = new ArrayDeque<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            this.frames[i] = new Page();
            this.freeList.addLast(i);
        }
        this.replacer = new LruReplacer(poolSize);
        this.closed = false;
    }

    private static PageStore diskManagerStore(DiskManager diskManager) {
        return new PageStore() {
            @Override
            public int allocatePage() throws IOException {
                return diskManager.allocatePage();
            }

            @Override
            public void readPage(int pageId, byte[] pageData) throws IOException {
                diskManager.readPage(pageId, pageData);
            }

            @Override
            public void writePage(int pageId, byte[] pageData) throws IOException {
                diskManager.writePage(pageId, pageData);
            }

            @Override
            public void flush() throws IOException {
                diskManager.flush();
            }
        };
    }

    /**
     * Fetches {@code pageId} from the buffer pool or loads it from disk, pinning the frame.
     *
     * <p>On a cache miss, the requested page is loaded into a temporary buffer before any victim
     * frame is modified or evicted. If reading or dirty-victim flushing fails, the previous cached
     * page and its exact LRU position remain intact.
     *
     * @param pageId zero-based disk page identifier
     * @return pinned {@link Page} frame
     * @throws BufferPoolFullException if all frames are currently pinned
     * @throws IOException             if disk read or dirty-victim write fails
     */
    public Page fetchPage(int pageId) throws IOException {
        poolLock.lock();
        try {
            ensureOpen();
            if (pageId < 0) {
                throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
            }

            Integer existingFrameId = pageTable.get(pageId);
            if (existingFrameId != null) {
                Page frame = frames[existingFrameId];
                frame.incrementPinCount();
                replacer.pin(existingFrameId);
                return frame;
            }

            boolean fromFreeList = !freeList.isEmpty();
            int candidateFrameId = fromFreeList ? freeList.peekFirst() : replacer.peekVictim();
            if (candidateFrameId == Constants.INVALID_PAGE_ID) {
                throw new BufferPoolFullException(
                        "All " + frames.length + " buffer pool frames are pinned"
                );
            }

            // Read into a staging buffer first so a failed read never corrupts an existing victim.
            byte[] staging = new byte[Constants.PAGE_SIZE];
            pageStore.readPage(pageId, staging);

            Page candidate = frames[candidateFrameId];
            int oldPageId = candidate.getPageId();
            if (oldPageId != Constants.INVALID_PAGE_ID) {
                flushFrameToDisk(candidate);
                pageTable.remove(oldPageId);
            }

            commitFrameSelection(fromFreeList, candidateFrameId);
            System.arraycopy(staging, 0, candidate.getData(), 0, Constants.PAGE_SIZE);
            candidate.setPageId(pageId);
            candidate.setPinCount(1);
            candidate.setDirty(false);
            pageTable.put(pageId, candidateFrameId);
            return candidate;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Allocates a new page on disk, assigns it a buffer frame, and returns it pinned.
     *
     * @return newly allocated and pinned {@link Page}
     * @throws BufferPoolFullException if all frames are currently pinned
     * @throws IOException             if dirty-victim flushing or page allocation fails
     */
    public Page newPage() throws IOException {
        poolLock.lock();
        try {
            ensureOpen();

            boolean fromFreeList = !freeList.isEmpty();
            int candidateFrameId = fromFreeList ? freeList.peekFirst() : replacer.peekVictim();
            if (candidateFrameId == Constants.INVALID_PAGE_ID) {
                throw new BufferPoolFullException(
                        "All " + frames.length + " buffer pool frames are pinned"
                );
            }

            Page candidate = frames[candidateFrameId];
            int oldPageId = candidate.getPageId();
            if (oldPageId != Constants.INVALID_PAGE_ID) {
                flushFrameToDisk(candidate);
            }

            int newPageId = pageStore.allocatePage();
            if (oldPageId != Constants.INVALID_PAGE_ID) {
                pageTable.remove(oldPageId);
            }

            commitFrameSelection(fromFreeList, candidateFrameId);
            candidate.reset();
            candidate.setPageId(newPageId);
            candidate.setPinCount(1);
            pageTable.put(newPageId, candidateFrameId);
            return candidate;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Releases one pin on {@code pageId}. When {@code pinCount} reaches zero, the frame becomes
     * eligible for LRU eviction.
     *
     * @param pageId  page identifier to unpin
     * @param isDirty {@code true} if the caller modified the page (sticky OR with existing dirty state)
     * @return {@code true} if the page was cached and pinned, {@code false} otherwise
     */
    public boolean unpinPage(int pageId, boolean isDirty) {
        poolLock.lock();
        try {
            ensureOpen();
            if (pageId < 0) {
                return false;
            }
            Integer frameId = pageTable.get(pageId);
            if (frameId == null) {
                return false;
            }
            Page frame = frames[frameId];
            if (frame.getPinCount() <= 0) {
                return false;
            }
            if (isDirty) {
                frame.setDirty(true);
            }
            frame.decrementPinCount();
            if (frame.getPinCount() == 0) {
                replacer.unpin(frameId);
            }
            return true;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Flushes a single cached page to {@link DiskManager} if it is dirty, acquiring the page read
     * latch while writing and clearing the dirty flag only after a successful write.
     *
     * @param pageId page identifier to flush
     * @return {@code true} if the page is present in the pool, {@code false} otherwise
     * @throws IOException if writing or forcing to disk fails
     */
    public boolean flushPage(int pageId) throws IOException {
        poolLock.lock();
        try {
            ensureOpen();
            if (pageId < 0) {
                return false;
            }
            Integer frameId = pageTable.get(pageId);
            if (frameId == null) {
                return false;
            }
            flushFrameToDisk(frames[frameId]);
            pageStore.flush();
            return true;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Flushes all dirty cached pages to {@link DiskManager} and forces data to disk.
     *
     * @throws IOException if any page write or force operation fails
     */
    public void flushAllPages() throws IOException {
        poolLock.lock();
        try {
            ensureOpen();
            flushAllPagesInternal();
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Removes an unpinned page from the buffer pool, discarding any dirty cached contents.
     *
     * <p>This method does not reclaim or erase the underlying page in the {@code .db} file;
     * on-disk free-page reclamation is deferred to a later phase.
     *
     * @param pageId page identifier to remove from cache
     * @return {@code true} if the page was not cached or was unpinned and removed;
     * {@code false} if the page is still pinned
     */
    public boolean deletePage(int pageId) {
        poolLock.lock();
        try {
            ensureOpen();
            if (pageId < 0) {
                throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
            }
            Integer frameId = pageTable.get(pageId);
            if (frameId == null) {
                return true;
            }
            Page frame = frames[frameId];
            if (frame.getPinCount() > 0) {
                return false;
            }

            replacer.pin(frameId);
            pageTable.remove(pageId);
            frame.reset();
            freeList.addLast(frameId);
            return true;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Returns the total frame capacity of this buffer pool.
     */
    public int getPoolSize() {
        return frames.length;
    }

    /**
     * Returns the number of unoccupied frames currently in the free list.
     */
    public int getFreeFrameCount() {
        poolLock.lock();
        try {
            return freeList.size();
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Returns {@code true} if this buffer pool has been closed.
     */
    public boolean isClosed() {
        poolLock.lock();
        try {
            return closed;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Verifies no pages are pinned, flushes all dirty pages to {@link DiskManager}, and marks
     * this buffer pool closed. Does not close the injected {@link DiskManager}.
     *
     * @throws IllegalStateException if any frame still has {@code pinCount > 0}
     * @throws IOException           if flushing fails (leaves manager open so {@code close()} can be retried)
     */
    @Override
    public void close() throws IOException {
        poolLock.lock();
        try {
            if (closed) {
                return;
            }
            for (Page frame : frames) {
                if (frame.getPinCount() > 0) {
                    throw new IllegalStateException(
                            "Cannot close BufferPoolManager while page " + frame.getPageId()
                                    + " is still pinned (pinCount=" + frame.getPinCount() + ")"
                    );
                }
            }
            flushAllPagesInternal();
            closed = true;
        } finally {
            poolLock.unlock();
        }
    }

    private void commitFrameSelection(boolean fromFreeList, int candidateFrameId) {
        if (fromFreeList) {
            freeList.pollFirst();
        } else {
            replacer.pin(candidateFrameId);
        }
    }

    private void flushAllPagesInternal() throws IOException {
        for (Page frame : frames) {
            if (frame.getPageId() != Constants.INVALID_PAGE_ID) {
                flushFrameToDisk(frame);
            }
        }
        pageStore.flush();
    }

    /**
     * Acquires the page read latch before inspecting {@code dirty} so concurrent writers holding
     * {@link Page#lockWrite()} must finish modifying and calling {@link Page#markDirty()} before
     * the page can be flushed. Clears {@code dirty} only after {@code writePage} succeeds.
     */
    private void flushFrameToDisk(Page frame) throws IOException {
        frame.lockRead();
        try {
            if (frame.isDirty()) {
                pageStore.writePage(frame.getPageId(), frame.getData());
                frame.clearDirty();
            }
        } finally {
            frame.unlockRead();
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("BufferPoolManager is closed");
        }
    }
}
