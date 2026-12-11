package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Value;
import com.minidb.common.Constants;
import com.minidb.common.RID;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BPlusTreePageTest {

    @Test
    void indexKeyNormalizesNegativeZeroRejectsNullAndNanAndMatchesJavaStringOrder() {
        IndexKey posZero = IndexKey.of(Value.ofDouble(0.0));
        IndexKey negZero = IndexKey.of(Value.ofDouble(-0.0));
        assertEquals(0, posZero.compareTo(negZero));
        assertEquals(posZero, negZero);
        assertEquals(posZero.hashCode(), negZero.hashCode());

        assertThrows(IllegalArgumentException.class, () -> IndexKey.of(Value.ofNull(DataType.INT)));
        assertThrows(IllegalArgumentException.class, () -> IndexKey.of(Value.ofDouble(Double.NaN)));
        assertThrows(IllegalArgumentException.class, () ->
                IndexKey.of(Value.ofVarchar("a".repeat(IndexKey.MAX_INDEX_KEY_BYTES + 1))));

        // Supplementary Unicode U+1F600 (UTF-16 high surrogate 0xD83D) < U+E000 in Java String.compareTo.
        String emoji = "\uD83D\uDE00";
        String privateUse = "\uE000";
        assertTrue(emoji.compareTo(privateUse) < 0);
        assertTrue(IndexKey.of(Value.ofVarchar(emoji)).compareTo(IndexKey.of(Value.ofVarchar(privateUse))) < 0);
    }

    @Test
    void leafPageCapacityCompactionAndKeyOnlyLookup() {
        Page page = new Page();
        page.lockWrite();
        try {
            LeafPage leaf = LeafPage.init(page, DataType.INT, Constants.INVALID_PAGE_ID);
            int inserted = 0;
            while (leaf.insertEntry(new IndexEntry(IndexKey.of(Value.ofInt(inserted / 3)), new RID(0, inserted)))) {
                inserted++;
            }
            // INT leaf capacity = (4096 - 28) / 20 = 203 entries.
            assertEquals(203, inserted);
            assertEquals(203, leaf.getEntryCount());

            // Key-only lower-bound seek locates first duplicate of key=10 cleanly.
            int first10 = leaf.findFirstSlotForKey(IndexKey.of(Value.ofInt(10)), true);
            assertEquals(30, first10);
            assertEquals(10, leaf.getEntry(first10).key().toValue().asInt());

            int after10 = leaf.findFirstSlotForKey(IndexKey.of(Value.ofInt(10)), false);
            assertEquals(33, after10);
            assertEquals(11, leaf.getEntry(after10).key().toValue().asInt());

            // Delete entries to fragment, then compact & verify exact used bytes.
            for (int i = 0; i < 60; i++) {
                assertTrue(leaf.deleteEntry(new IndexEntry(IndexKey.of(Value.ofInt(i / 3)), new RID(0, i))));
            }
            int used = leaf.compactAndGetUsedBytes();
            assertEquals(143 * 20, used);
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void internalPageWorstCaseVarcharFitsAtLeastThreeEntriesAndDetectsCorruption() {
        Page page = new Page();
        page.lockWrite();
        try {
            InternalPage internal = InternalPage.init(page, DataType.VARCHAR, Constants.INVALID_PAGE_ID, 10);
            String maxStr = "k".repeat(IndexKey.MAX_INDEX_KEY_BYTES - 1);
            assertTrue(internal.insertEntry(new InternalPage.InternalEntry(
                    new IndexEntry(IndexKey.of(Value.ofVarchar(maxStr + "a")), new RID(0, 1)), 11)));
            assertTrue(internal.insertEntry(new InternalPage.InternalEntry(
                    new IndexEntry(IndexKey.of(Value.ofVarchar(maxStr + "b")), new RID(0, 2)), 12)));
            assertTrue(internal.insertEntry(new InternalPage.InternalEntry(
                    new IndexEntry(IndexKey.of(Value.ofVarchar(maxStr + "c")), new RID(0, 3)), 13)));
            assertFalse(internal.insertEntry(new InternalPage.InternalEntry(
                    new IndexEntry(IndexKey.of(Value.ofVarchar(maxStr + "d")), new RID(0, 4)), 14)));
            assertEquals(3, internal.getEntryCount());
            assertEquals(List.of(10, 11, 12, 13), internal.getAllChildPageIds());
        } finally {
            page.unlockWrite();
        }

        // Corrupt magic / unsorted entries -> fails open().
        Page badMagic = new Page();
        badMagic.lockRead();
        try {
            assertThrows(IllegalStateException.class, () -> LeafPage.open(badMagic, DataType.INT));
        } finally {
            badMagic.unlockRead();
        }

        Page wrongType = new Page();
        wrongType.lockWrite();
        try {
            LeafPage.init(wrongType, DataType.INT, -1);
            assertThrows(IllegalStateException.class, () -> InternalPage.open(wrongType, DataType.INT));
            assertThrows(IllegalStateException.class, () -> LeafPage.open(wrongType, DataType.BIGINT));
        } finally {
            wrongType.unlockWrite();
        }
    }
}
