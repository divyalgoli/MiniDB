package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PageImageTest {

    @TempDir
    Path tempDir;

    private static byte[] filled(int value) {
        byte[] image = new byte[Constants.PAGE_SIZE];
        Arrays.fill(image, (byte) value);
        return image;
    }

    private static void fill(Page page, int value) {
        Arrays.fill(page.getData(), (byte) value);
    }

    @Test
    void detachedCopyRequiresTheWriteLatch() {
        Page page = new Page();
        assertThrows(IllegalStateException.class, page::detachedCopy);
        page.lockRead();
        try {
            assertThrows(IllegalStateException.class, page::detachedCopy);
        } finally {
            page.unlockRead();
        }
    }

    @Test
    void detachedCopyIsIndependentAndCarriesOnlyBytesAndPageId() {
        Page page = new Page();
        page.setPageId(7);
        page.setPinCount(2);
        page.lockWrite();
        try {
            fill(page, 3);
            page.markDirty();
            page.setPageLSN(9000L);

            Page copy = page.detachedCopy();

            assertNotSame(page.getData(), copy.getData());
            assertArrayEquals(page.getData(), copy.getData());
            assertEquals(7, copy.getPageId());
            assertEquals(0, copy.getPinCount());
            assertFalse(copy.isDirty());
            assertEquals(Constants.INVALID_LSN, copy.getPageLSN());
            assertThrows(IllegalStateException.class, copy::markDirty); // its latch is separate and free

            copy.lockWrite();
            fill(copy, 4);
            copy.unlockWrite();
            assertArrayEquals(filled(3), page.getData());
            fill(page, 5);
            assertArrayEquals(filled(4), copy.getData());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void installImageSwapsTheReferenceAndLeavesTheOldImageWhole() {
        Page page = new Page();
        page.lockWrite();
        try {
            fill(page, 1);
            byte[] old = page.getData();
            byte[] next = filled(2);

            page.installImage(next, 9000L);

            assertSame(next, page.getData());
            assertArrayEquals(filled(1), old);
            assertArrayEquals(filled(2), next);
            assertEquals(2, page.asByteBuffer().get(0));
            assertEquals(9000L, page.getPageLSN());
            assertTrue(page.isDirty());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void installImageRequiresTheWriteLatch() {
        Page page = new Page();
        byte[] before = page.getData();
        assertThrows(IllegalStateException.class, () -> page.installImage(filled(1), 9000L));
        page.lockRead();
        try {
            assertThrows(IllegalStateException.class, () -> page.installImage(filled(1), 9000L));
        } finally {
            page.unlockRead();
        }
        assertSame(before, page.getData());
        assertEquals(Constants.INVALID_LSN, page.getPageLSN());
        assertFalse(page.isDirty());
    }

    @Test
    void rejectedInstallChangesNothing() {
        Page page = new Page();
        page.lockWrite();
        try {
            byte[] current = page.getData();
            assertThrows(NullPointerException.class, () -> page.installImage(null, 9000L));
            assertThrows(IllegalArgumentException.class,
                    () -> page.installImage(new byte[Constants.PAGE_SIZE - 1], 9000L));
            assertThrows(IllegalArgumentException.class,
                    () -> page.installImage(new byte[Constants.PAGE_SIZE + 1], 9000L));
            assertThrows(IllegalArgumentException.class, () -> page.installImage(current, 9000L));
            assertThrows(IllegalArgumentException.class, () -> page.installImage(filled(1), 0L));
            assertThrows(IllegalArgumentException.class, () -> page.installImage(filled(1), -1L));
            assertSame(current, page.getData());
            assertEquals(Constants.INVALID_LSN, page.getPageLSN());
            assertFalse(page.isDirty());

            page.installImage(filled(2), 9000L);
            byte[] installed = page.getData();
            assertThrows(IllegalArgumentException.class, () -> page.installImage(filled(3), 9000L));
            assertThrows(IllegalArgumentException.class, () -> page.installImage(filled(3), 8999L));
            assertSame(installed, page.getData());
            assertArrayEquals(filled(2), installed);
            assertEquals(9000L, page.getPageLSN());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void latchedReaderSeesTheWholeNewImageAfterTheWriterReleases() throws Exception {
        Page page = new Page();
        CountDownLatch readerStarted = new CountDownLatch(1);
        page.lockWrite();
        CompletableFuture<List<Object>> seen;
        try {
            seen = CompletableFuture.supplyAsync(() -> {
                readerStarted.countDown();
                page.lockRead();
                try {
                    return List.<Object>of(page.getData().clone(), page.getPageLSN(), page.isDirty());
                } finally {
                    page.unlockRead();
                }
            });
            assertTrue(readerStarted.await(10, TimeUnit.SECONDS));
            page.installImage(filled(6), 9000L);
        } finally {
            page.unlockWrite();
        }
        List<Object> result = seen.get(10, TimeUnit.SECONDS);
        assertArrayEquals(filled(6), (byte[]) result.get(0));
        assertEquals(9000L, result.get(1));
        assertEquals(true, result.get(2));
    }

    @Test
    void installedImageFollowsTheWalRuleAndIsClearedOnFrameReuse() throws IOException {
        List<Long> flushed = new ArrayList<>();
        WalLogController wal = new WalLogController() {
            @Override
            public void flushTo(long targetLSN) {
                flushed.add(targetLSN);
            }

            @Override
            public boolean isUnusable() {
                return false;
            }
        };
        try (DiskManager disk = new DiskManager(tempDir.resolve("image.db"))) {
            BufferPoolManager pool = new BufferPoolManager(1, disk, wal);
            Page page = pool.newPage();
            int id = page.getPageId();
            page.lockWrite();
            try {
                page.installImage(filled(8), 9000L);
            } finally {
                page.unlockWrite();
            }

            assertTrue(pool.flushPage(id));

            assertEquals(List.of(9000L), flushed);
            assertFalse(page.isDirty());
            byte[] onDisk = new byte[Constants.PAGE_SIZE];
            disk.readPage(id, onDisk);
            assertArrayEquals(filled(8), onDisk);

            assertTrue(pool.unpinPage(id, false));
            Page reused = pool.newPage();
            assertArrayEquals(filled(0), reused.getData());
            assertEquals(Constants.INVALID_LSN, reused.getPageLSN());
        }
    }
}
