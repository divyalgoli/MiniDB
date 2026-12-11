package com.minidb.storage;

import com.minidb.common.Constants;
import com.minidb.common.RID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SlottedPageTest {

    @TempDir
    Path tempDir;

    @Test
    void ridValidatesNonNegativePageAndSlotIds() {
        RID rid = new RID(0, 3);
        assertEquals(0, rid.pageId());
        assertEquals(3, rid.slotId());

        assertThrows(IllegalArgumentException.class, () -> new RID(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new RID(0, -1));
    }

    @Test
    void initSetsHeaderAndSupportsVariableLengthInsertReadDeleteAndReuse() {
        Page page = new Page();
        page.lockWrite();
        try {
            SlottedPage sp = SlottedPage.init(page);
            assertTrue(page.isDirty());
            assertEquals(Constants.INVALID_PAGE_ID, sp.getNextPageId());
            assertEquals(Constants.INVALID_PAGE_ID, sp.getPrevPageId());
            assertEquals(0, sp.getSlotCount());
            assertEquals(Constants.PAGE_SIZE, sp.getFreeSpacePointer());
            assertEquals(Constants.PAGE_SIZE - SlottedPage.HEADER_SIZE, sp.getContiguousFreeSpace());

            byte[] r0 = "alpha".getBytes(StandardCharsets.UTF_8);
            byte[] r1 = "beta-record-payload".getBytes(StandardCharsets.UTF_8);
            byte[] r2 = "gamma".getBytes(StandardCharsets.UTF_8);

            assertEquals(Optional.of(0), sp.insertRecord(r0));
            assertEquals(Optional.of(1), sp.insertRecord(r1));
            assertEquals(Optional.of(2), sp.insertRecord(r2));
            assertEquals(3, sp.getSlotCount());

            assertArrayEquals(r0, sp.getRecord(0).orElseThrow());
            assertArrayEquals(r1, sp.getRecord(1).orElseThrow());
            assertArrayEquals(r2, sp.getRecord(2).orElseThrow());

            // Delete slot 1 -> canonical tombstone (offset=0, length=-1); slotCount & other IDs unchanged.
            assertTrue(sp.deleteRecord(1));
            assertFalse(sp.deleteRecord(1));
            assertTrue(sp.getRecord(1).isEmpty());
            assertArrayEquals(r0, sp.getRecord(0).orElseThrow());
            assertArrayEquals(r2, sp.getRecord(2).orElseThrow());

            ByteBuffer raw = page.asByteBuffer();
            assertEquals(0, raw.getInt(SlottedPage.HEADER_SIZE + SlottedPage.SLOT_SIZE));
            assertEquals(-1, raw.getInt(SlottedPage.HEADER_SIZE + SlottedPage.SLOT_SIZE + 4));

            // Inserting a new record reuses deleted slot 1 without advancing slotCount.
            byte[] r1New = "delta".getBytes(StandardCharsets.UTF_8);
            assertEquals(Optional.of(1), sp.insertRecord(r1New));
            assertEquals(3, sp.getSlotCount());
            assertArrayEquals(r1New, sp.getRecord(1).orElseThrow());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void insertReturnsEmptyWhenFullAndCompactsFragmentedSpaceWhilePreservingSlotIds() {
        Page page = new Page();
        page.lockWrite();
        try {
            SlottedPage sp = SlottedPage.init(page);

            // Insert 3 large records (~1300 bytes each -> 3900 + 16 + 24 = 3940 used).
            byte[] rec0 = filledBytes(1300, (byte) 1);
            byte[] rec1 = filledBytes(1300, (byte) 2);
            byte[] rec2 = filledBytes(1300, (byte) 3);

            assertEquals(Optional.of(0), sp.insertRecord(rec0));
            assertEquals(Optional.of(1), sp.insertRecord(rec1));
            assertEquals(Optional.of(2), sp.insertRecord(rec2));

            // Page has ~156 bytes free -> inserting 1200 bytes fails cleanly.
            assertTrue(sp.insertRecord(filledBytes(1200, (byte) 4)).isEmpty());

            // Delete middle record (slot 1): contiguous free is still ~156 bytes,
            // but total available space is ~1456 bytes -> insert triggers compaction & reuses slot 1.
            assertTrue(sp.deleteRecord(1));
            byte[] rec3 = filledBytes(1200, (byte) 5);
            assertEquals(Optional.of(1), sp.insertRecord(rec3));
            assertEquals(3, sp.getSlotCount());

            assertArrayEquals(rec0, sp.getRecord(0).orElseThrow());
            assertArrayEquals(rec3, sp.getRecord(1).orElseThrow());
            assertArrayEquals(rec2, sp.getRecord(2).orElseThrow());

            // Explicit compact preserves all active records & slot IDs.
            sp.compact();
            assertArrayEquals(rec0, sp.getRecord(0).orElseThrow());
            assertArrayEquals(rec3, sp.getRecord(1).orElseThrow());
            assertArrayEquals(rec2, sp.getRecord(2).orElseThrow());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void handlesExactDynamicCapacityAndInvalidPayloadsOrSlotIds() {
        Page page = new Page();
        page.lockWrite();
        try {
            SlottedPage sp = SlottedPage.init(page);
            int maxSingleRecord = Constants.PAGE_SIZE - SlottedPage.HEADER_SIZE - SlottedPage.SLOT_SIZE;

            assertThrows(IllegalArgumentException.class, () -> sp.insertRecord(null));
            assertThrows(IllegalArgumentException.class, () -> sp.insertRecord(new byte[0]));
            assertThrows(IllegalArgumentException.class, () -> sp.getRecord(0));
            assertThrows(IllegalArgumentException.class, () -> sp.deleteRecord(-1));

            assertTrue(sp.insertRecord(filledBytes(maxSingleRecord + 1, (byte) 9)).isEmpty());
            assertEquals(0, sp.getSlotCount());

            byte[] exactFit = filledBytes(maxSingleRecord, (byte) 7);
            assertEquals(Optional.of(0), sp.insertRecord(exactFit));
            assertEquals(0, sp.getContiguousFreeSpace());
            assertArrayEquals(exactFit, sp.getRecord(0).orElseThrow());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void updateRecordHandlesSmallerLargerCompactedAndInsufficientSpaceSafely() {
        Page page = new Page();
        page.lockWrite();
        try {
            SlottedPage sp = SlottedPage.init(page);

            byte[] s0 = filledBytes(1200, (byte) 10);
            byte[] s1 = filledBytes(1200, (byte) 20);
            byte[] s2 = filledBytes(1200, (byte) 30);

            assertEquals(Optional.of(0), sp.insertRecord(s0));
            assertEquals(Optional.of(1), sp.insertRecord(s1));
            assertEquals(Optional.of(2), sp.insertRecord(s2));

            // Smaller update in place preserves slotId 0 and leaves dead gap.
            byte[] s0Small = filledBytes(400, (byte) 11);
            assertTrue(sp.updateRecord(0, s0Small));
            assertArrayEquals(s0Small, sp.getRecord(0).orElseThrow());

            // Larger update fitting into existing contiguous space (remaining ~456 bytes -> replace 200 with 300).
            byte[] s0SlightlyLarger = filledBytes(420, (byte) 12);
            assertTrue(sp.updateRecord(0, s0SlightlyLarger));
            assertArrayEquals(s0SlightlyLarger, sp.getRecord(0).orElseThrow());

            // Larger update exceeding contiguous free space, but fitting via compaction reclaiming dead gaps.
            byte[] s0MuchLarger = filledBytes(1500, (byte) 13);
            assertTrue(sp.updateRecord(0, s0MuchLarger));
            assertArrayEquals(s0MuchLarger, sp.getRecord(0).orElseThrow());
            assertArrayEquals(s1, sp.getRecord(1).orElseThrow());
            assertArrayEquals(s2, sp.getRecord(2).orElseThrow());

            // Insufficient space update returns false and preserves original record intact.
            byte[] tooLarge = filledBytes(2000, (byte) 99);
            assertFalse(sp.updateRecord(0, tooLarge));
            assertArrayEquals(s0MuchLarger, sp.getRecord(0).orElseThrow());
            assertArrayEquals(s1, sp.getRecord(1).orElseThrow());
            assertArrayEquals(s2, sp.getRecord(2).orElseThrow());

            // Cannot update deleted slot.
            assertTrue(sp.deleteRecord(1));
            assertThrows(IllegalArgumentException.class, () -> sp.updateRecord(1, filledBytes(10, (byte) 1)));
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void detectsCorruptedHeadersTombstonesAndSlotEntries() {
        // Uninitialized zeroed page has freeSpacePointer=0 < HEADER_SIZE.
        Page uninitialized = new Page();
        uninitialized.lockRead();
        try {
            assertThrows(IllegalStateException.class, () -> SlottedPage.open(uninitialized));
        } finally {
            uninitialized.unlockRead();
        }

        // Negative slotCount.
        Page badSlotCount = initializedPage();
        writeHeaderInt(badSlotCount, 8, -3);
        assertOpenFails(badSlotCount);

        // freeSpacePointer beyond PAGE_SIZE.
        Page badFreePtr = initializedPage();
        writeHeaderInt(badFreePtr, 12, Constants.PAGE_SIZE + 1);
        assertOpenFails(badFreePtr);

        // Deleted tombstone with non-zero offset.
        Page badTombstone = pageWithOneRecord();
        badTombstone.lockWrite();
        try {
            badTombstone.asByteBuffer().putInt(SlottedPage.HEADER_SIZE, 128);
            badTombstone.asByteBuffer().putInt(SlottedPage.HEADER_SIZE + 4, -1);
        } finally {
            badTombstone.unlockWrite();
        }
        assertOpenFails(badTombstone);

        // Active slot with zero length.
        Page zeroLengthSlot = pageWithOneRecord();
        zeroLengthSlot.lockWrite();
        try {
            zeroLengthSlot.asByteBuffer().putInt(SlottedPage.HEADER_SIZE + 4, 0);
        } finally {
            zeroLengthSlot.unlockWrite();
        }
        assertOpenFails(zeroLengthSlot);

        // Active slot extending past PAGE_SIZE.
        Page overflowSlot = pageWithOneRecord();
        overflowSlot.lockWrite();
        try {
            overflowSlot.asByteBuffer().putInt(SlottedPage.HEADER_SIZE, Constants.PAGE_SIZE - 4);
            overflowSlot.asByteBuffer().putInt(SlottedPage.HEADER_SIZE + 4, 16);
        } finally {
            overflowSlot.unlockWrite();
        }
        assertOpenFails(overflowSlot);

        // Overlapping active slot payloads.
        Page overlapping = initializedPage();
        overlapping.lockWrite();
        try {
            SlottedPage sp = SlottedPage.open(overlapping);
            sp.insertRecord(filledBytes(20, (byte) 1));
            sp.insertRecord(filledBytes(20, (byte) 2));
            ByteBuffer buf = overlapping.asByteBuffer();
            // Point slot 1 inside slot 0's payload range.
            int slot0Offset = buf.getInt(SlottedPage.HEADER_SIZE);
            buf.putInt(SlottedPage.HEADER_SIZE + SlottedPage.SLOT_SIZE, slot0Offset + 5);
        } finally {
            overlapping.unlockWrite();
        }
        assertOpenFails(overlapping);
    }

    @Test
    void slottedPagesPersistAcrossBufferPoolAndDiskManagerReopen() throws IOException {
        Path dbFile = tempDir.resolve("slotted_integration.db");
        RID rid0;
        RID rid1;
        RID rid2;
        byte[] payload0 = "user:1:alice".getBytes(StandardCharsets.UTF_8);
        byte[] payload1 = "user:2:bob-updated".getBytes(StandardCharsets.UTF_8);
        byte[] payload2 = "user:3:charlie".getBytes(StandardCharsets.UTF_8);

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            Page page = bpm.newPage();
            int pageId = page.getPageId();
            page.lockWrite();
            try {
                SlottedPage sp = SlottedPage.init(page);
                sp.setNextPageId(42);
                sp.setPrevPageId(7);
                int s0 = sp.insertRecord(payload0).orElseThrow();
                int s1 = sp.insertRecord("user:2:bob".getBytes(StandardCharsets.UTF_8)).orElseThrow();
                int s2 = sp.insertRecord(payload2).orElseThrow();

                assertTrue(sp.updateRecord(s1, payload1));
                assertTrue(sp.deleteRecord(s0));
                int reusedSlot = sp.insertRecord(payload0).orElseThrow();
                assertEquals(s0, reusedSlot);

                rid0 = new RID(pageId, s0);
                rid1 = new RID(pageId, s1);
                rid2 = new RID(pageId, s2);
            } finally {
                page.unlockWrite();
            }
            assertTrue(bpm.unpinPage(pageId, false));
            bpm.close();
        }

        try (DiskManager reopenedDm = new DiskManager(dbFile);
             BufferPoolManager reopenedBpm = new BufferPoolManager(2, reopenedDm)) {

            Page page = reopenedBpm.fetchPage(rid0.pageId());
            page.lockRead();
            try {
                SlottedPage sp = SlottedPage.open(page);
                assertEquals(42, sp.getNextPageId());
                assertEquals(7, sp.getPrevPageId());
                assertArrayEquals(payload0, sp.getRecord(rid0.slotId()).orElseThrow());
                assertArrayEquals(payload1, sp.getRecord(rid1.slotId()).orElseThrow());
                assertArrayEquals(payload2, sp.getRecord(rid2.slotId()).orElseThrow());
            } finally {
                page.unlockRead();
            }
            assertTrue(reopenedBpm.unpinPage(rid0.pageId(), false));
        }
    }

    private static Page initializedPage() {
        Page page = new Page();
        page.lockWrite();
        try {
            SlottedPage.init(page);
        } finally {
            page.unlockWrite();
        }
        return page;
    }

    private static Page pageWithOneRecord() {
        Page page = initializedPage();
        page.lockWrite();
        try {
            SlottedPage.open(page).insertRecord(filledBytes(16, (byte) 3));
        } finally {
            page.unlockWrite();
        }
        return page;
    }

    private static void writeHeaderInt(Page page, int offset, int value) {
        page.lockWrite();
        try {
            page.asByteBuffer().order(ByteOrder.LITTLE_ENDIAN).putInt(offset, value);
        } finally {
            page.unlockWrite();
        }
    }

    private static void assertOpenFails(Page page) {
        page.lockRead();
        try {
            assertThrows(IllegalStateException.class, () -> SlottedPage.open(page));
        } finally {
            page.unlockRead();
        }
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) (value + (i & 0x0F));
        }
        return bytes;
    }
}
