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
 * latch. A WAL-enforced pool additionally takes the log's internal lock last (pool lock, then
 * page read latch, then WAL), and forces the log while holding the pool lock.
 *
 * <p><strong>Modes:</strong> The two-argument constructors create a <em>legacy</em> pool with no
 * WAL checks. Constructors taking a {@link WalLogController} create a <em>strict</em> pool, which
 * forces the log through a dirty page's {@code pageLSN} before writing that page and refuses to
 * write a dirty page that has none. {@link #forBootstrap} creates a WAL-attached pool that may
 * write unlogged pages of a new database until {@link #completeBootstrap()} makes it strict.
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

    /** Callback invoked while allocating a new page so WAL {@code PAGE_ALLOCATE} is durable before disk extension. */
    @FunctionalInterface
    public interface AllocationLogger {
        long logAndForceAllocation(int newPageId, int prevPageCount) throws IOException;
    }

    interface PageStore {
        int getPageCount();

        int allocatePage() throws IOException;

        void readPage(int pageId, byte[] pageData) throws IOException;

        void writePage(int pageId, byte[] pageData) throws IOException;

        void flush() throws IOException;

        /** Returns {@code false} once this store can no longer do I/O. */
        default boolean isAvailable() {
            return true;
        }
    }

    private final PageStore pageStore;
    private final Page[] frames;
    private final Map<Integer, Integer> pageTable;
    private final Deque<Integer> freeList;
    private final LruReplacer replacer;
    private final ReentrantLock poolLock = new ReentrantLock();
    private final WalLogController walController; // null in legacy mode

    private boolean bootstrapping; // guarded by poolLock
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

    /**
     * Creates a strict WAL-enforced buffer pool.
     *
     * @param poolSize      number of in-memory frames (must be {@code > 0})
     * @param diskManager   underlying disk page manager (caller retains close ownership)
     * @param walController log to force before any dirty page write (caller retains close ownership)
     */
    public BufferPoolManager(int poolSize, DiskManager diskManager, WalLogController walController) {
        this(poolSize,
                diskManagerStore(Objects.requireNonNull(diskManager, "diskManager must not be null")),
                walController);
    }

    BufferPoolManager(int poolSize, PageStore pageStore) {
        this(poolSize, pageStore, null, false);
    }

    BufferPoolManager(int poolSize, PageStore pageStore, WalLogController walController) {
        this(poolSize, pageStore,
                Objects.requireNonNull(walController, "walController must not be null"), false);
    }

    private BufferPoolManager(
            int poolSize,
            PageStore pageStore,
            WalLogController walController,
            boolean bootstrapping
    ) {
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
        this.walController = walController;
        this.bootstrapping = bootstrapping;
        this.closed = false;
    }

    /**
     * Creates a WAL-attached pool in bootstrap mode, for initializing an empty database. Until
     * {@link #completeBootstrap()} succeeds, dirty pages without a {@code pageLSN} may be written.
     * Pages that do have one still follow WAL-before-data.
     *
     * @throws IllegalStateException if the database already has pages
     */
    public static BufferPoolManager forBootstrap(
            int poolSize,
            DiskManager diskManager,
            WalLogController walController
    ) {
        Objects.requireNonNull(diskManager, "diskManager must not be null");
        return forBootstrap(poolSize, diskManagerStore(diskManager), walController, diskManager.getPageCount());
    }

    static BufferPoolManager forBootstrap(
            int poolSize,
            PageStore pageStore,
            WalLogController walController,
            int existingPageCount
    ) {
        Objects.requireNonNull(walController, "walController must not be null");
        if (existingPageCount != 0) {
            throw new IllegalStateException(
                    "Bootstrap requires an empty database, found " + existingPageCount + " pages"
            );
        }
        return new BufferPoolManager(poolSize, pageStore, walController, true);
    }

    /**
     * Writes and forces every dirty page, then switches this pool to strict mode permanently.
     * If writing or forcing fails, the pool stays in bootstrap mode and the call can be retried.
     *
     * @throws IllegalStateException if the pool is not in bootstrap mode or any page is pinned
     * @throws IOException           if the log is unusable or flushing fails
     */
    public void completeBootstrap() throws IOException {
        poolLock.lock();
        try {
            ensureOpen();
            if (!bootstrapping) {
                throw new IllegalStateException("Buffer pool is not in bootstrap mode");
            }
            ensureNoPinnedPages("complete bootstrap of");
            flushAllPagesInternal();
            bootstrapping = false;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Returns {@code false} once the underlying store can no longer do I/O, for example because
     * its {@code DiskManager} was closed or lost its channel. Cached pages may still be served.
     * Takes no lock.
     */
    public boolean isStorageAvailable() {
        return pageStore.isAvailable();
    }

    /**
     * Returns {@code true} if every dirty page write requires a forced log: always for a strict
     * pool, never for a legacy pool, and for a bootstrap pool only after
     * {@link #completeBootstrap()} succeeds.
     */
    public boolean isWalEnforced() {
        poolLock.lock();
        try {
            return walController != null && !bootstrapping;
        } finally {
            poolLock.unlock();
        }
    }

    /** Returns the number of allocated pages in the backing store. */
    public int getPageCount() {
        return pageStore.getPageCount();
    }

    /** Returns the controller supplied at construction, or {@code null} for a legacy pool. */
    public WalLogController getWalController() {
        return walController;
    }

    /**
     * Returns {@code true} while this pool may still write unlogged dirty pages of a new database.
     */
    public boolean isBootstrapping() {
        poolLock.lock();
        try {
            return bootstrapping;
        } finally {
            poolLock.unlock();
        }
    }

    private static PageStore diskManagerStore(DiskManager diskManager) {
        return new PageStore() {
            @Override
            public boolean isAvailable() {
                return !diskManager.isClosed();
            }

            @Override
            public int getPageCount() {
                return diskManager.getPageCount();
            }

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
            candidate.resetPageLSN();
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
     * Reserves a buffer frame (evicting and flushing any dirty victim first), invokes
     * {@code logger} to append and force {@code PAGE_ALLOCATE}, extends the backing store only after
     * WAL durability succeeds, and returns the new pinned frame with {@code pageLSN = allocLSN}.
     *
     * @throws IllegalStateException   if not in strict WAL-enforced mode or closed
     * @throws BufferPoolFullException if all frames are currently pinned
     * @throws IOException             if dirty-victim flush, WAL logging/force, or disk allocation fails
     */
    public Page newPageWithLog(AllocationLogger logger) throws IOException {
        Objects.requireNonNull(logger, "logger must not be null");
        poolLock.lock();
        try {
            ensureOpen();
            if (!isWalEnforced()) {
                throw new IllegalStateException("WAL-logged page allocation requires a strict WAL-enforced pool");
            }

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

            int nextPageId = pageStore.getPageCount();
            long allocLSN = logger.logAndForceAllocation(nextPageId, nextPageId);
            if (allocLSN <= Constants.INVALID_LSN) {
                throw new IllegalStateException("Invalid allocation LSN returned: " + allocLSN);
            }

            int newPageId = pageStore.allocatePage();
            if (newPageId != nextPageId) {
                throw new IOException(
                        "Allocated pageId mismatch: expected " + nextPageId + ", got " + newPageId
                );
            }
            if (oldPageId != Constants.INVALID_PAGE_ID) {
                pageTable.remove(oldPageId);
            }

            commitFrameSelection(fromFreeList, candidateFrameId);
            candidate.lockWrite();
            try {
                candidate.reset();
                candidate.setPageId(newPageId);
                candidate.setPinCount(1);
                candidate.setPageLSN(allocLSN);
            } finally {
                candidate.unlockWrite();
            }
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
            ensureNoPinnedPages("close");
            flushAllPagesInternal();
            closed = true;
        } finally {
            poolLock.unlock();
        }
    }

    /**
     * Discards all cached frames (including dirty or pinned uncommitted/IN_DOUBT frames) without
     * writing to {@link DiskManager} and marks this pool closed. Used during fail-stop shutdown.
     */
    public void closeDiscardingDirtyOnFailStop() {
        poolLock.lock();
        try {
            if (closed) {
                return;
            }
            for (int i = 0; i < frames.length; i++) {
                Page frame = frames[i];
                frame.lockWrite();
                try {
                    frame.reset();
                } finally {
                    frame.unlockWrite();
                }
                replacer.pin(i);
            }
            pageTable.clear();
            freeList.clear();
            closed = true;
        } finally {
            poolLock.unlock();
        }
    }

    private void ensureNoPinnedPages(String action) {
        for (Page frame : frames) {
            if (frame.getPinCount() > 0) {
                throw new IllegalStateException(
                        "Cannot " + action + " BufferPoolManager while page " + frame.getPageId()
                                + " is still pinned (pinCount=" + frame.getPinCount() + ")"
                );
            }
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
     * the page can be flushed. In a WAL-attached pool the log is forced first. Clears
     * {@code dirty} only after {@code writePage} succeeds. All dirty-page writes go through here.
     */
    private void flushFrameToDisk(Page frame) throws IOException {
        frame.lockRead();
        try {
            if (frame.isDirty()) {
                enforceWalBeforeData(frame);
                pageStore.writePage(frame.getPageId(), frame.getData());
                frame.clearDirty();
            }
        } finally {
            frame.unlockRead();
        }
    }

    private void enforceWalBeforeData(Page frame) throws IOException {
        if (walController == null) {
            return;
        }
        if (walController.isUnusable()) {
            throw new IOException("Refusing to write page " + frame.getPageId() + ": WAL is unusable");
        }
        long pageLSN = frame.getPageLSN();
        if (pageLSN != Constants.INVALID_LSN) {
            walController.flushTo(pageLSN);
        } else if (!bootstrapping) {
            throw new IllegalStateException(
                    "Refusing to write dirty page " + frame.getPageId() + " that has no pageLSN"
            );
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("BufferPoolManager is closed");
        }
    }
}
