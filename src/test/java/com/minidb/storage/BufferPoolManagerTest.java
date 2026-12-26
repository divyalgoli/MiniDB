package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BufferPoolManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void evictsUnpinnedPagesInLruOrderAndProtectsPinnedPages() throws IOException {
        Path dbFile = tempDir.resolve("eviction.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            assertEquals(2, bpm.getPoolSize());
            assertEquals(2, bpm.getFreeFrameCount());

            Page p0 = bpm.newPage();
            int id0 = p0.getPageId();
            writeMarker(p0, (byte) 0x10);
            assertTrue(bpm.unpinPage(id0, false));

            Page p1 = bpm.newPage();
            int id1 = p1.getPageId();
            writeMarker(p1, (byte) 0x20);
            // Keep id1 pinned; fetch/allocate id2 must evict id0 (unpinned LRU).
            Page p2 = bpm.newPage();
            int id2 = p2.getPageId();
            writeMarker(p2, (byte) 0x30);

            assertEquals(0, bpm.getFreeFrameCount());

            // Both frames (id1 and id2) are pinned -> BufferPoolFullException.
            assertThrows(BufferPoolFullException.class, bpm::newPage);
            assertThrows(BufferPoolFullException.class, () -> bpm.fetchPage(id0));

            // Unpin id1 and id2, then verify id0 persisted and loads back.
            assertTrue(bpm.unpinPage(id1, false));
            assertTrue(bpm.unpinPage(id2, false));

            Page reloaded0 = bpm.fetchPage(id0);
            assertEquals((byte) 0x10, readMarker(reloaded0));
            assertTrue(bpm.unpinPage(id0, false));
        }
    }

    @Test
    void dirtyPagesPersistAcrossEvictionAndReopenAndDirtyFlagIsSticky() throws IOException {
        Path dbFile = tempDir.resolve("dirty_persist.db");

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            Page p0 = bpm.newPage();
            int id0 = p0.getPageId();
            writeMarker(p0, (byte) 0x41);

            // Second borrower pins id0 and unpins clean, first unpins dirty -> dirty must stick.
            Page p0Again = bpm.fetchPage(id0);
            assertSame(p0, p0Again);
            assertEquals(2, p0.getPinCount());
            assertTrue(bpm.unpinPage(id0, false));
            assertTrue(bpm.unpinPage(id0, true));
            assertTrue(p0.isDirty());

            // Fill remaining frame and force eviction of id0.
            Page p1 = bpm.newPage();
            writeMarker(p1, (byte) 0x42);
            assertTrue(bpm.unpinPage(p1.getPageId(), true));

            Page p2 = bpm.newPage();
            writeMarker(p2, (byte) 0x43);
            assertTrue(bpm.unpinPage(p2.getPageId(), true));
        }

        try (DiskManager reopenedDm = new DiskManager(dbFile);
             BufferPoolManager reopenedBpm = new BufferPoolManager(2, reopenedDm)) {
            Page f0 = reopenedBpm.fetchPage(0);
            Page f1 = reopenedBpm.fetchPage(1);
            assertEquals((byte) 0x41, readMarker(f0));
            assertEquals((byte) 0x42, readMarker(f1));
            assertTrue(reopenedBpm.unpinPage(0, false));
            assertTrue(reopenedBpm.unpinPage(1, false));

            Page f2 = reopenedBpm.fetchPage(2);
            assertEquals((byte) 0x43, readMarker(f2));
            assertTrue(reopenedBpm.unpinPage(2, false));
        }
    }

    @Test
    void failedFetchPreservesVictimContentsAndExactLruPosition() throws IOException {
        Path dbFile = tempDir.resolve("failed_fetch_lru.db");

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            // Pre-allocate 3 pages on disk: page 0, 1, 2.
            Page p0 = bpm.newPage();
            writeMarker(p0, (byte) 0xA0);
            assertTrue(bpm.unpinPage(0, true));

            Page p1 = bpm.newPage();
            writeMarker(p1, (byte) 0xA1);
            assertTrue(bpm.unpinPage(1, true));

            // Flush and allocate page 2, then reload [0 (LRU), 1 (MRU)].
            bpm.flushAllPages();
            Page p2 = bpm.newPage();
            writeMarker(p2, (byte) 0xA2);
            assertTrue(bpm.unpinPage(2, true));
            bpm.flushAllPages();

            // Put page 0 at LRU and page 1 at MRU in pool.
            assertTrue(bpm.deletePage(2));
            Page f0 = bpm.fetchPage(0);
            writeMarker(f0, (byte) 0xB0); // Make LRU victim dirty too
            assertTrue(bpm.unpinPage(0, false));
            Page f1 = bpm.fetchPage(1);
            assertTrue(bpm.unpinPage(1, false));

            // Attempt to fetch non-existent page 99 -> DiskManager throws IllegalArgumentException.
            assertThrows(IllegalArgumentException.class, () -> bpm.fetchPage(99));

            // Page 0 must remain cached, dirty, unpinned, and STILL at LRU head.
            // Fetching page 2 must evict page 0 (flushing 0xB0 to disk), NOT page 1.
            Page f2 = bpm.fetchPage(2);
            assertEquals((byte) 0xA2, readMarker(f2));
            assertTrue(bpm.unpinPage(2, false));

            // Verify page 1 is still cached (only 1 uncached page needed to confirm page 0 was evicted):
            // Verify page 0's dirty write 0xB0 was flushed when page 2 evicted it.
            byte[] diskPage0 = new byte[Constants.PAGE_SIZE];
            dm.readPage(0, diskPage0);
            assertEquals((byte) 0xB0, diskPage0[0]);

            // Verify page 1 remained in cache by checking page 1 has not been evicted yet:
            // Pin page 2, fetch page 1 -> if page 1 was evicted, fetching 1 would evict 2 (impossible since pinned!).
            Page pinned2 = bpm.fetchPage(2);
            Page hit1 = bpm.fetchPage(1);
            assertEquals((byte) 0xA1, readMarker(hit1));
            assertTrue(bpm.unpinPage(2, false));
            assertTrue(bpm.unpinPage(1, false));
        }
    }

    @Test
    void failedReadIOExceptionPreservesVictimAndExactLruOrder() throws IOException {
        Path dbFile = tempDir.resolve("failed_read_io_lru.db");
        try (DiskManager dm = new DiskManager(dbFile)) {
            int pageA = dm.allocatePage();
            int pageB = dm.allocatePage();
            int uncached1 = dm.allocatePage();
            int uncached2 = dm.allocatePage();

            byte[] uncached1Data = filledPage((byte) 0xC1);
            byte[] uncached2Data = filledPage((byte) 0xC2);
            dm.writePage(uncached1, uncached1Data);
            dm.writePage(uncached2, uncached2Data);

            FaultyPageStore store = new FaultyPageStore(dm);
            BufferPoolManager bpm = new BufferPoolManager(2, store);

            // Populate pool with two dirty, unpinned pages: pageA (LRU), pageB (MRU).
            byte[] dirtyAData = filledPage((byte) 0xA1);
            byte[] dirtyBData = filledPage((byte) 0xB2);

            Page frameA = bpm.fetchPage(pageA);
            writeBytes(frameA, dirtyAData);
            assertTrue(bpm.unpinPage(pageA, false));

            Page frameB = bpm.fetchPage(pageB);
            writeBytes(frameB, dirtyBData);
            assertTrue(bpm.unpinPage(pageB, false));

            // Fail read on valid uncached page; must throw IOException without evicting or reordering LRU.
            store.failReads = true;
            assertThrows(IOException.class, () -> bpm.fetchPage(uncached1));

            // Recover and fetch another valid uncached page; pageA (LRU) must be evicted, not pageB.
            store.failReads = false;
            Page fetched2 = bpm.fetchPage(uncached2);
            assertEquals((byte) 0xC2, readMarker(fetched2));
            assertTrue(bpm.unpinPage(uncached2, false));

            // Verify pageA's dirty data was preserved and flushed upon eviction.
            byte[] onDiskA = new byte[Constants.PAGE_SIZE];
            dm.readPage(pageA, onDiskA);
            assertArrayEquals(dirtyAData, onDiskA);

            // Verify pageB remained cached in memory (fetching with failReads=true hits cache, not disk).
            store.failReads = true;
            Page hitB = bpm.fetchPage(pageB);
            hitB.lockRead();
            try {
                assertArrayEquals(dirtyBData, hitB.getData());
            } finally {
                hitB.unlockRead();
            }
            assertTrue(bpm.unpinPage(pageB, false));

            store.failReads = false;
            bpm.close();
        }
    }

    @Test
    void failedWriteDuringEvictionPreservesVictimAndLruOrder() throws IOException {
        Path dbFile = tempDir.resolve("failed_write_evict.db");
        try (DiskManager dm = new DiskManager(dbFile)) {
            FaultyPageStore store = new FaultyPageStore(dm);
            BufferPoolManager bpm = new BufferPoolManager(2, store);

            Page p0 = bpm.newPage();
            writeMarker(p0, (byte) 0x11);
            assertTrue(bpm.unpinPage(0, true));

            Page p1 = bpm.newPage();
            writeMarker(p1, (byte) 0x22);
            assertTrue(bpm.unpinPage(1, true));

            // Simulate transient write I/O error during eviction of dirty victim page 0.
            store.failWrites = true;
            assertThrows(IOException.class, bpm::newPage);

            // Victim 0 must still be in cache, dirty, unpinned, and at LRU head (page 1 stays MRU).
            store.failWrites = false;
            Page p2 = bpm.newPage();
            assertEquals(2, p2.getPageId());
            assertTrue(bpm.unpinPage(2, false));

            // Verify page 0's dirty 0x11 data was flushed to disk when page 2 evicted it.
            byte[] onDisk0 = new byte[Constants.PAGE_SIZE];
            dm.readPage(0, onDisk0);
            assertEquals((byte) 0x11, onDisk0[0]);

            // Verify page 1 remained cached by pinning page 2 and fetching page 1 (if evicted, pool would fail).
            Page pinned2 = bpm.fetchPage(2);
            Page hit1 = bpm.fetchPage(1);
            assertEquals((byte) 0x22, readMarker(hit1));
            assertTrue(bpm.unpinPage(2, false));
            assertTrue(bpm.unpinPage(1, false));
            bpm.close();
        }
    }

    @Test
    void deletePageDiscardsDirtyCacheWithoutWritingDiskAndRejectsPinned() throws IOException {
        Path dbFile = tempDir.resolve("delete_page.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            Page p0 = bpm.newPage();
            int id0 = p0.getPageId();
            writeMarker(p0, (byte) 0x55);
            assertTrue(bpm.unpinPage(id0, true));
            assertTrue(bpm.flushPage(id0)); // Disk now has 0x55

            // Modify again in cache without flushing.
            Page dirty0 = bpm.fetchPage(id0);
            writeMarker(dirty0, (byte) 0x99);

            // Cannot delete while pinned.
            assertFalse(bpm.deletePage(id0));
            assertTrue(bpm.unpinPage(id0, true));

            // Unpinned delete succeeds, frees the frame, and discards 0x99.
            assertTrue(bpm.deletePage(id0));
            assertEquals(2, bpm.getFreeFrameCount());

            // Deleting an uncached page is a valid no-op returning true.
            assertTrue(bpm.deletePage(id0));

            byte[] onDisk = new byte[Constants.PAGE_SIZE];
            dm.readPage(id0, onDisk);
            assertEquals((byte) 0x55, onDisk[0]);
        }
    }

    @Test
    void concurrentFlushObservesDirtyPageMarkedUnderWriteLockBeforeUnpin() throws Exception {
        Path dbFile = tempDir.resolve("dirty_race.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm);
             ExecutorService executor = Executors.newFixedThreadPool(2)) {

            Page initial = bpm.newPage();
            int pageId = initial.getPageId();
            assertTrue(bpm.unpinPage(pageId, false));

            CountDownLatch afterUnlock = new CountDownLatch(1);
            CountDownLatch afterFlush = new CountDownLatch(1);

            byte[] expectedPayload = new byte[Constants.PAGE_SIZE];
            Arrays.fill(expectedPayload, (byte) 0x5A);

            Future<?> writerFuture = executor.submit(() -> {
                Page page = bpm.fetchPage(pageId);
                page.lockWrite();
                try {
                    System.arraycopy(expectedPayload, 0, page.getData(), 0, Constants.PAGE_SIZE);
                    page.markDirty();
                } finally {
                    page.unlockWrite();
                }

                // Pause intentionally BEFORE calling unpinPage.
                afterUnlock.countDown();
                assertTrue(afterFlush.await(5, TimeUnit.SECONDS));
                assertTrue(bpm.unpinPage(pageId, false));
                return null;
            });

            Future<?> flusherFuture = executor.submit(() -> {
                assertTrue(afterUnlock.await(5, TimeUnit.SECONDS));
                bpm.flushAllPages();
                afterFlush.countDown();
                return null;
            });

            writerFuture.get(10, TimeUnit.SECONDS);
            flusherFuture.get(10, TimeUnit.SECONDS);

            byte[] persisted = new byte[Constants.PAGE_SIZE];
            dm.readPage(pageId, persisted);
            assertArrayEquals(expectedPayload, persisted);
        }
    }

    @Test
    void concurrentFlushWaitsForActiveWriteLatchAndWritesConsistentBytes() throws Exception {
        Path dbFile = tempDir.resolve("flush_latch_order.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm);
             ExecutorService executor = Executors.newFixedThreadPool(2)) {

            Page initial = bpm.newPage();
            int pageId = initial.getPageId();
            assertTrue(bpm.unpinPage(pageId, false));

            CountDownLatch writerAcquiredLatch = new CountDownLatch(1);
            CountDownLatch flusherStarted = new CountDownLatch(1);

            byte[] expected = new byte[Constants.PAGE_SIZE];
            Arrays.fill(expected, (byte) 0x3C);

            Page writerPage = bpm.fetchPage(pageId);
            writerPage.lockWrite();
            writerAcquiredLatch.countDown();

            Future<Boolean> flusherFuture = executor.submit(() -> {
                assertTrue(writerAcquiredLatch.await(5, TimeUnit.SECONDS));
                flusherStarted.countDown();
                return bpm.flushPage(pageId);
            });

            assertTrue(flusherStarted.await(5, TimeUnit.SECONDS));
            try {
                // Write complete pattern in two halves while holding write lock; flusher cannot read torn bytes.
                Arrays.fill(writerPage.getData(), 0, Constants.PAGE_SIZE / 2, (byte) 0x3C);
                Arrays.fill(writerPage.getData(), Constants.PAGE_SIZE / 2, Constants.PAGE_SIZE, (byte) 0x3C);
                writerPage.markDirty();
            } finally {
                writerPage.unlockWrite();
            }

            assertTrue(flusherFuture.get(10, TimeUnit.SECONDS));
            assertTrue(bpm.unpinPage(pageId, false));

            byte[] onDisk = new byte[Constants.PAGE_SIZE];
            dm.readPage(pageId, onDisk);
            assertArrayEquals(expected, onDisk);
        }
    }

    @Test
    void markDirtyWithoutWriteLockIsRejected() throws IOException {
        Path dbFile = tempDir.resolve("mark_dirty_guard.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {
            Page page = bpm.newPage();
            assertThrows(IllegalStateException.class, page::markDirty);
            assertTrue(bpm.unpinPage(page.getPageId(), false));
        }
    }

    @Test
    void closeRefusesPinnedPagesRemainsOpenOnFailureIsIdempotentAndLeavesDiskManagerUsable() throws IOException {
        Path dbFile = tempDir.resolve("lifecycle.db");
        try (DiskManager dm = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(2, dm);

            Page p0 = bpm.newPage();
            int id0 = p0.getPageId();
            writeMarker(p0, (byte) 0x77);

            // Cannot close while pinned; manager remains open.
            assertThrows(IllegalStateException.class, bpm::close);
            assertFalse(bpm.isClosed());

            assertTrue(bpm.unpinPage(id0, true));

            // Close flushes dirty pages and marks manager closed.
            bpm.close();
            assertTrue(bpm.isClosed());

            // Idempotent repeat close.
            bpm.close();
            assertTrue(bpm.isClosed());

            // Operations after close throw IllegalStateException.
            assertThrows(IllegalStateException.class, bpm::newPage);
            assertThrows(IllegalStateException.class, () -> bpm.fetchPage(id0));
            assertThrows(IllegalStateException.class, () -> bpm.unpinPage(id0, false));
            assertThrows(IllegalStateException.class, () -> bpm.flushPage(id0));
            assertThrows(IllegalStateException.class, bpm::flushAllPages);
            assertThrows(IllegalStateException.class, () -> bpm.deletePage(id0));

            // Injected DiskManager must still be open and usable.
            assertEquals(1, dm.getPageCount());
            byte[] buf = new byte[Constants.PAGE_SIZE];
            dm.readPage(id0, buf);
            assertEquals((byte) 0x77, buf[0]);
            int nextPage = dm.allocatePage();
            assertEquals(1, nextPage);
        }
    }

    @Test
    void closeRemainsOpenWhenFlushThrowsIOExceptionAndAllowsRetry() throws IOException {
        Path dbFile = tempDir.resolve("close_io_fail.db");
        try (DiskManager dm = new DiskManager(dbFile)) {
            FaultyPageStore store = new FaultyPageStore(dm);
            BufferPoolManager bpm = new BufferPoolManager(2, store);

            Page p0 = bpm.newPage();
            int id0 = p0.getPageId();
            writeMarker(p0, (byte) 0x66);
            assertTrue(bpm.unpinPage(id0, true));

            // Transient IOException during close()->flushAllPagesInternal().
            store.failWrites = true;
            assertThrows(IOException.class, bpm::close);
            assertFalse(bpm.isClosed());

            // Recover and retry close(); dirty data must now flush cleanly.
            store.failWrites = false;
            bpm.close();
            assertTrue(bpm.isClosed());

            byte[] onDisk = new byte[Constants.PAGE_SIZE];
            dm.readPage(id0, onDisk);
            assertEquals((byte) 0x66, onDisk[0]);
        }
    }

    @Test
    void concurrentWorkersUpdateDistinctPagesWithoutPinLeaks() throws Exception {
        Path dbFile = tempDir.resolve("concurrent_pool.db");
        int pageCount = 6;
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(3, dm);
             ExecutorService executor = Executors.newFixedThreadPool(4)) {

            for (int i = 0; i < pageCount; i++) {
                Page p = bpm.newPage();
                assertTrue(bpm.unpinPage(p.getPageId(), false));
            }
            bpm.flushAllPages();

            CountDownLatch startGate = new CountDownLatch(1);
            Semaphore pinPermits = new Semaphore(3);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                final int threadId = t;
                futures.add(executor.submit(() -> {
                    assertTrue(startGate.await(5, TimeUnit.SECONDS));
                    for (int round = 0; round < 30; round++) {
                        int pageId = (threadId + round) % pageCount;
                        pinPermits.acquire();
                        try {
                            Page p = bpm.fetchPage(pageId);
                            try {
                                p.lockWrite();
                                try {
                                    p.getData()[pageId] = (byte) (pageId + 1);
                                    p.markDirty();
                                } finally {
                                    p.unlockWrite();
                                }
                            } finally {
                                assertTrue(bpm.unpinPage(pageId, false));
                            }
                        } finally {
                            pinPermits.release();
                        }
                    }
                    return null;
                }));
            }

            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }

            bpm.close();
            assertTrue(bpm.isClosed());

            byte[] verify = new byte[Constants.PAGE_SIZE];
            for (int i = 0; i < pageCount; i++) {
                dm.readPage(i, verify);
                assertEquals((byte) (i + 1), verify[i]);
            }
        }
    }

    private static byte[] filledPage(byte seed) {
        byte[] data = new byte[Constants.PAGE_SIZE];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (seed + (i & 0x0F));
        }
        return data;
    }

    private static void writeBytes(Page page, byte[] bytes) {
        page.lockWrite();
        try {
            System.arraycopy(bytes, 0, page.getData(), 0, Constants.PAGE_SIZE);
            page.markDirty();
        } finally {
            page.unlockWrite();
        }
    }

    private static void writeMarker(Page page, byte marker) {
        page.lockWrite();
        try {
            Arrays.fill(page.getData(), marker);
            page.markDirty();
        } finally {
            page.unlockWrite();
        }
    }

    private static byte readMarker(Page page) {
        page.lockRead();
        try {
            return page.getData()[0];
        } finally {
            page.unlockRead();
        }
    }

    private static final class FaultyPageStore implements BufferPoolManager.PageStore {
        private final DiskManager delegate;
        boolean failReads;
        boolean failWrites;

        FaultyPageStore(DiskManager delegate) {
            this.delegate = delegate;
        }

        @Override
        public int getPageCount() {
            return delegate.getPageCount();
        }

        @Override
        public int allocatePage() throws IOException {
            return delegate.allocatePage();
        }

        @Override
        public void readPage(int pageId, byte[] pageData) throws IOException {
            if (failReads) {
                throw new IOException("Simulated disk read failure");
            }
            delegate.readPage(pageId, pageData);
        }

        @Override
        public void writePage(int pageId, byte[] pageData) throws IOException {
            if (failWrites) {
                throw new IOException("Simulated disk write failure");
            }
            delegate.writePage(pageId, pageData);
        }

        @Override
        public void flush() throws IOException {
            if (failWrites) {
                throw new IOException("Simulated disk flush failure");
            }
            delegate.flush();
        }
    }
}
