package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DiskManagerTest {

    @TempDir
    Path tempDir;

    @Test
    void constantsDefine4096BytePages() {
        assertEquals(4096, Constants.PAGE_SIZE);
        assertEquals(-1, Constants.INVALID_PAGE_ID);
    }

    @Test
    void newDatabaseStartsEmptyAndAllocatesZeroedSequentialPages() throws IOException {
        Path dbFile = tempDir.resolve("nested").resolve("minidb.db");

        try (DiskManager dm = new DiskManager(dbFile)) {
            assertEquals(0, dm.getPageCount());
            assertTrue(Files.exists(dbFile));
            assertEquals(0L, Files.size(dbFile));

            int p0 = dm.allocatePage();
            int p1 = dm.allocatePage();
            int p2 = dm.allocatePage();

            assertEquals(0, p0);
            assertEquals(1, p1);
            assertEquals(2, p2);
            assertEquals(3, dm.getPageCount());
            assertEquals(3L * Constants.PAGE_SIZE, Files.size(dbFile));

            byte[] expectedZeros = new byte[Constants.PAGE_SIZE];
            byte[] actual = new byte[Constants.PAGE_SIZE];
            Arrays.fill(actual, (byte) 0x7F);

            dm.readPage(p1, actual);
            assertArrayEquals(expectedZeros, actual);
        }
    }

    @Test
    void writeAndReadRoundTripMultiplePagesWithoutCrossPageCorruption() throws IOException {
        Path dbFile = tempDir.resolve("roundtrip.db");

        byte[] page0Data = patternPage(0);
        byte[] page1Data = patternPage(73);
        byte[] page2Data = patternPage(199);
        byte[] updatedPage1 = patternPage(251);

        try (DiskManager dm = new DiskManager(dbFile)) {
            int p0 = dm.allocatePage();
            int p1 = dm.allocatePage();
            int p2 = dm.allocatePage();

            dm.writePage(p0, page0Data);
            dm.writePage(p1, page1Data);
            dm.writePage(p2, page2Data);
            dm.writePage(p1, updatedPage1);
            dm.flush();

            byte[] readBuf = new byte[Constants.PAGE_SIZE];
            dm.readPage(p0, readBuf);
            assertArrayEquals(page0Data, readBuf);

            dm.readPage(p1, readBuf);
            assertArrayEquals(updatedPage1, readBuf);

            dm.readPage(p2, readBuf);
            assertArrayEquals(page2Data, readBuf);
        }
    }

    @Test
    void dataPersistsAcrossCloseAndReopen() throws IOException {
        Path dbFile = tempDir.resolve("persist.db");

        byte[] page0Data = patternPage(11);
        byte[] page1Data = patternPage(42);
        byte[] page2Data = patternPage(99);

        try (DiskManager dm = new DiskManager(dbFile)) {
            assertEquals(0, dm.allocatePage());
            assertEquals(1, dm.allocatePage());
            dm.writePage(0, page0Data);
            dm.writePage(1, page1Data);
            dm.flush();
        }

        try (DiskManager reopened = new DiskManager(dbFile)) {
            assertEquals(2, reopened.getPageCount());

            byte[] readBuf = new byte[Constants.PAGE_SIZE];
            reopened.readPage(0, readBuf);
            assertArrayEquals(page0Data, readBuf);

            reopened.readPage(1, readBuf);
            assertArrayEquals(page1Data, readBuf);

            int p2 = reopened.allocatePage();
            assertEquals(2, p2);
            assertEquals(3, reopened.getPageCount());
            reopened.writePage(p2, page2Data);
        }

        try (DiskManager reopenedAgain = new DiskManager(dbFile)) {
            assertEquals(3, reopenedAgain.getPageCount());
            byte[] readBuf = new byte[Constants.PAGE_SIZE];
            reopenedAgain.readPage(2, readBuf);
            assertArrayEquals(page2Data, readBuf);
        }
    }

    @Test
    void rejectsOutOfBoundsPageIdsAndInvalidBufferSizes() throws IOException {
        Path dbFile = tempDir.resolve("bounds.db");

        try (DiskManager dm = new DiskManager(dbFile)) {
            byte[] validBuf = new byte[Constants.PAGE_SIZE];

            // Empty database rejects page 0 and negative IDs.
            assertThrows(IllegalArgumentException.class, () -> dm.readPage(0, validBuf));
            assertThrows(IllegalArgumentException.class, () -> dm.writePage(0, validBuf));
            assertThrows(IllegalArgumentException.class, () -> dm.readPage(-1, validBuf));

            int p0 = dm.allocatePage();
            assertEquals(0, p0);

            assertThrows(IllegalArgumentException.class, () -> dm.readPage(1, validBuf));
            assertThrows(IllegalArgumentException.class, () -> dm.writePage(1, validBuf));
            assertThrows(IllegalArgumentException.class, () -> dm.writePage(-1, validBuf));

            assertThrows(IllegalArgumentException.class, () -> dm.readPage(0, null));
            assertThrows(IllegalArgumentException.class, () -> dm.writePage(0, null));
            assertThrows(IllegalArgumentException.class, () -> dm.readPage(0, new byte[Constants.PAGE_SIZE - 1]));
            assertThrows(IllegalArgumentException.class, () -> dm.writePage(0, new byte[Constants.PAGE_SIZE + 1]));
        }
    }

    @Test
    void rejectsOperationsAfterCloseAndIsIdempotentOnClose() throws IOException {
        Path dbFile = tempDir.resolve("closed.db");
        DiskManager dm = new DiskManager(dbFile);
        int p0 = dm.allocatePage();
        assertFalse(dm.isClosed());

        dm.close();
        assertTrue(dm.isClosed());
        dm.close(); // Second close should be a safe no-op.

        byte[] buf = new byte[Constants.PAGE_SIZE];
        assertThrows(IllegalStateException.class, dm::allocatePage);
        assertThrows(IllegalStateException.class, () -> dm.readPage(p0, buf));
        assertThrows(IllegalStateException.class, () -> dm.writePage(p0, buf));
        assertThrows(IllegalStateException.class, dm::flush);
    }

    @Test
    void rejectsUnalignedCorruptedDatabaseFile() throws IOException {
        Path dbFile = tempDir.resolve("corrupt.db");
        byte[] corrupt = new byte[Constants.PAGE_SIZE + 123];
        corrupt[corrupt.length - 1] = 1; // an all-zero incomplete page would be repaired instead
        Files.write(dbFile, corrupt);

        assertThrows(IOException.class, () -> new DiskManager(dbFile));
    }

    private static byte[] patternPage(int seed) {
        byte[] data = new byte[Constants.PAGE_SIZE];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) ((i * 31 + seed) & 0xFF);
        }
        return data;
    }
}
