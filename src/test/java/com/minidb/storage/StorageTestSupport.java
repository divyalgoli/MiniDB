package com.minidb.storage;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

/**
 * Test-only fault-injection helper exposing package-private {@link BufferPoolManager.PageStore}
 * to test suites outside {@code com.minidb.storage} without polluting production APIs.
 */
public final class StorageTestSupport {

    private StorageTestSupport() {
    }

    public static BufferPoolManager newFaultyBufferPool(int poolSize, DiskManager dm, FaultController controller) {
        Objects.requireNonNull(dm, "dm must not be null");
        Objects.requireNonNull(controller, "controller must not be null");
        return new BufferPoolManager(poolSize, new FaultyPageStore(dm, controller));
    }

    public static BufferPoolManager newFaultyStrictBufferPool(
            int poolSize,
            DiskManager dm,
            WalLogController walController,
            FaultController controller
    ) {
        Objects.requireNonNull(dm, "dm must not be null");
        Objects.requireNonNull(walController, "walController must not be null");
        Objects.requireNonNull(controller, "controller must not be null");
        return new BufferPoolManager(poolSize, new FaultyPageStore(dm, controller), walController);
    }

    public static final class FaultController {
        public volatile boolean failReads;
        public volatile boolean failWrites;
        public volatile boolean failAllocates;
        public volatile boolean failFlushes;
        public volatile IntPredicate failWritePagePredicate = pageId -> false;
        public volatile IntPredicate failReadPagePredicate = pageId -> false;
        public final AtomicInteger remainingSuccessfulWrites = new AtomicInteger(-1);
        public final AtomicInteger remainingSuccessfulAllocates = new AtomicInteger(-1);

        public void reset() {
            failReads = false;
            failWrites = false;
            failAllocates = false;
            failFlushes = false;
            failWritePagePredicate = pageId -> false;
            failReadPagePredicate = pageId -> false;
            remainingSuccessfulWrites.set(-1);
            remainingSuccessfulAllocates.set(-1);
        }
    }

    private static final class FaultyPageStore implements BufferPoolManager.PageStore {
        private final DiskManager delegate;
        private final FaultController controller;

        FaultyPageStore(DiskManager delegate, FaultController controller) {
            this.delegate = delegate;
            this.controller = controller;
        }

        @Override
        public boolean isAvailable() {
            return !delegate.isClosed();
        }

        @Override
        public int getPageCount() {
            return delegate.getPageCount();
        }

        @Override
        public int allocatePage() throws IOException {
            if (controller.failAllocates || consumeFailureBudget(controller.remainingSuccessfulAllocates)) {
                throw new IOException("Simulated allocatePage failure");
            }
            return delegate.allocatePage();
        }

        @Override
        public void readPage(int pageId, byte[] pageData) throws IOException {
            if (controller.failReads || controller.failReadPagePredicate.test(pageId)) {
                throw new IOException("Simulated readPage failure for page " + pageId);
            }
            delegate.readPage(pageId, pageData);
        }

        @Override
        public void writePage(int pageId, byte[] pageData) throws IOException {
            if (controller.failWrites
                    || controller.failWritePagePredicate.test(pageId)
                    || consumeFailureBudget(controller.remainingSuccessfulWrites)) {
                throw new IOException("Simulated writePage failure for page " + pageId);
            }
            delegate.writePage(pageId, pageData);
        }

        @Override
        public void flush() throws IOException {
            if (controller.failFlushes || controller.failWrites) {
                throw new IOException("Simulated flush failure");
            }
            delegate.flush();
        }

        private static boolean consumeFailureBudget(AtomicInteger counter) {
            while (true) {
                int current = counter.get();
                if (current < 0) {
                    return false;
                }
                if (current == 0) {
                    return true;
                }
                if (counter.compareAndSet(current, current - 1)) {
                    return false;
                }
            }
        }
    }
}
