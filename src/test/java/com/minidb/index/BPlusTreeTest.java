package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Value;
import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BPlusTreeTest {

    @TempDir
    Path tempDir;

    private static PageOwnership testOwnership() {
        return new PageOwnership() {
            private final Set<Integer> claimed = new HashSet<>();

            @Override
            public synchronized void claimPage(int pageId) {
                if (!claimed.add(pageId)) {
                    throw new IllegalStateException("Duplicate page claim: " + pageId);
                }
            }

            @Override
            public synchronized void releasePage(int pageId) {
                claimed.remove(pageId);
            }

            @Override
            public synchronized boolean ownsPage(int pageId) {
                return claimed.contains(pageId);
            }
        };
    }

    @Test
    void multiLevelSplitsSearchDuplicateKeysAndKeyOnlyRangeScans() throws IOException {
        Path dbFile = tempDir.resolve("btree_splits.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.INT, ownership);

            // Insert 600 keys with duplicates (3 RIDs per key for 0..199) -> triggers leaf + internal splits.
            for (int i = 0; i < 600; i++) {
                int k = (i * 7) % 200;
                tree.insert(IndexKey.of(Value.ofInt(k)), new RID(i / 20, i));
            }
            tree.validateStructure();

            // Verify internal root grew (root != leaf).
            Page rootPage = bpm.fetchPage(tree.getRootPageId());
            rootPage.lockRead();
            try {
                assertEquals(BPlusTreePage.PAGE_TYPE_INTERNAL, BPlusTreePage.readPageType(rootPage, DataType.INT));
            } finally {
                rootPage.unlockRead();
                bpm.unpinPage(tree.getRootPageId(), false);
            }

            // Duplicate key lookup returns all 3 RIDs.
            for (int k = 0; k < 200; k++) {
                assertEquals(3, tree.search(IndexKey.of(Value.ofInt(k))).size());
            }

            // Key-only inclusive & exclusive range boundaries.
            List<RID> closedRange = tree.rangeScan(new IndexRange(
                    IndexKey.of(Value.ofInt(10)), true, IndexKey.of(Value.ofInt(12)), true
            ));
            assertEquals(9, closedRange.size());

            List<RID> openRange = tree.rangeScan(new IndexRange(
                    IndexKey.of(Value.ofInt(10)), false, IndexKey.of(Value.ofInt(12)), false
            ));
            assertEquals(3, openRange.size());

            List<RID> upperOnly = tree.rangeScan(new IndexRange(
                    null, false, IndexKey.of(Value.ofInt(2)), false
            ));
            assertEquals(6, upperOnly.size());

            assertTrue(tree.rangeScan(new IndexRange(
                    IndexKey.of(Value.ofInt(5)), false, IndexKey.of(Value.ofInt(5)), false
            )).isEmpty());
        }
    }

    @Test
    void supportsSmallBufferPoolCapacityOneAcrossSplitsSearchRangeAndMerge() throws IOException {
        Path dbFile = tempDir.resolve("btree_pool1.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {

            PageOwnership ownership = testOwnership();
            // Long VARCHAR keys force height >= 3 with ~40 keys.
            BPlusTree tree = BPlusTree.create(bpm, DataType.VARCHAR, ownership);
            List<IndexEntry> inserted = new ArrayList<>();
            for (int i = 0; i < 45; i++) {
                IndexKey key = IndexKey.of(Value.ofVarchar(String.format("key-%03d-", i) + "p".repeat(500)));
                RID rid = new RID(0, i);
                tree.insert(key, rid);
                inserted.add(new IndexEntry(key, rid));
            }
            tree.validateStructure();

            assertEquals(45, tree.rangeScan(new IndexRange(null, false, null, false)).size());
            assertEquals(1, tree.search(inserted.get(22).key()).size());

            // Delete all entries -> exercises borrowing, merging, and root contraction under poolSize = 1.
            for (IndexEntry e : inserted) {
                assertTrue(tree.delete(e.key(), e.rid()));
            }
            tree.validateStructure();
            assertTrue(tree.scanAllEntries().isEmpty());
        }
    }

    @Test
    void emptyLeafBorrowFromMultiEntrySiblingAndMergeWithSingleEntrySibling() throws IOException {
        Path dbFile = tempDir.resolve("btree_leaf_rebalance.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.VARCHAR, ownership);

            // Insert 6 entries of ~900B each so 2 leaves exist with 3 entries each (and parent internal node).
            List<IndexEntry> entries = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                IndexKey key = IndexKey.of(Value.ofVarchar(String.format("k%02d-", i) + "a".repeat(900)));
                RID rid = new RID(0, i);
                tree.insert(key, rid);
                entries.add(new IndexEntry(key, rid));
            }
            tree.validateStructure();

            // Delete entries from leftmost leaf until it empties (right sibling still has >= 2 entries -> borrows).
            assertTrue(tree.delete(entries.get(0).key(), entries.get(0).rid()));
            assertTrue(tree.delete(entries.get(1).key(), entries.get(1).rid()));
            // Deleting the last remaining entry in left leaf triggers empty-leaf borrow from right sibling!
            assertTrue(tree.delete(entries.get(2).key(), entries.get(2).rid()));
            tree.validateStructure();
            assertEquals(3, tree.scanAllEntries().size());

            // Delete remaining entries down to 0 -> triggers single-entry merge & root contraction.
            assertTrue(tree.delete(entries.get(3).key(), entries.get(3).rid()));
            assertTrue(tree.delete(entries.get(4).key(), entries.get(4).rid()));
            assertTrue(tree.delete(entries.get(5).key(), entries.get(5).rid()));
            tree.validateStructure();
            assertEquals(0, tree.scanAllEntries().size());
        }
    }

    @Test
    void multiLevelMinimumKeyPropagationAndSeparatorUpdateTriggeringParentSplit() throws IOException {
        Path dbFile = tempDir.resolve("btree_sep_prop.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.VARCHAR, ownership);

            // Build height >= 3 tree with short first keys followed by a long key in internal subtree,
            // then delete the short first key so ancestor separator grows and propagates.
            List<IndexEntry> all = new ArrayList<>();
            for (int i = 0; i < 24; i++) {
                String val = (i % 4 == 0)
                        ? String.format("s%02d", i)
                        : String.format("s%02d-", i) + "m".repeat(900);
                IndexEntry e = new IndexEntry(IndexKey.of(Value.ofVarchar(val)), new RID(0, i));
                tree.insert(e.key(), e.rid());
                all.add(e);
            }
            tree.validateStructure();

            // Delete all short separator keys at subtree minimums -> forces multi-level propagation & long separator updates.
            for (int i = 0; i < 24; i += 4) {
                assertTrue(tree.delete(all.get(i).key(), all.get(i).rid()));
                tree.validateStructure();
            }

            for (int i = 0; i < 24; i++) {
                List<RID> found = tree.search(all.get(i).key());
                if (i % 4 == 0) {
                    assertTrue(found.isEmpty());
                } else {
                    assertEquals(List.of(all.get(i).rid()), found);
                }
            }
        }
    }

    @Test
    void emptyInternalNodeBorrowAndNonEmptyOpportunisticUnderflowRemainValid() throws IOException {
        Path dbFile = tempDir.resolve("btree_internal_borrow.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.VARCHAR, ownership);

            // Insert large 950B keys so internal nodes have few entries (~3-4) and height >= 3,
            // then delete selectively from one side to trigger internal borrow & non-empty underflow.
            List<IndexEntry> entries = new ArrayList<>();
            for (int i = 0; i < 36; i++) {
                IndexEntry e = new IndexEntry(
                        IndexKey.of(Value.ofVarchar(String.format("z%03d-", i) + "q".repeat(950))),
                        new RID(0, i)
                );
                tree.insert(e.key(), e.rid());
                entries.add(e);
            }
            tree.validateStructure();

            for (int i = 0; i < 18; i++) {
                assertTrue(tree.delete(entries.get(i).key(), entries.get(i).rid()));
                tree.validateStructure();
            }
            assertEquals(18, tree.scanAllEntries().size());
        }
    }

    @Test
    void emptyInternalNodeExceedingMergeBudgetBorrowsAndNonEmptyUnderflowStopsCleanly() throws IOException {
        Path dbFile = tempDir.resolve("btree_internal_edge.db");
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.VARCHAR, ownership);

            // Insert 12 ~980B keys so internal nodes have few large entries, forcing an internal borrow when one child empties.
            List<IndexEntry> entries = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                IndexEntry e = new IndexEntry(
                        IndexKey.of(Value.ofVarchar(String.format("a%03d-", i) + "r".repeat(980))),
                        new RID(0, i)
                );
                tree.insert(e.key(), e.rid());
                entries.add(e);
            }
            tree.validateStructure();

            // Delete from the upper half so right internal node loses entries while left has 3+ large entries (>4072 combined).
            for (int i = 19; i >= 12; i--) {
                assertTrue(tree.delete(entries.get(i).key(), entries.get(i).rid()));
                tree.validateStructure();
            }
            assertEquals(12, tree.scanAllEntries().size());

            // Now test non-empty opportunistic underflow (<50% bytes) where sibling cannot donate without <50% and merge > 4068B.
            Path underflowDb = tempDir.resolve("btree_nonempty_underflow.db");
            try (DiskManager dm2 = new DiskManager(underflowDb);
                 BufferPoolManager bpm2 = new BufferPoolManager(4, dm2)) {
                BPlusTree t2 = BPlusTree.create(bpm2, DataType.VARCHAR, testOwnership());
                List<IndexEntry> list = new ArrayList<>();
                for (int i = 0; i < 6; i++) {
                    IndexEntry e = new IndexEntry(
                            IndexKey.of(Value.ofVarchar(String.format("u%02d-", i) + "x".repeat(940))),
                            new RID(0, i)
                    );
                    t2.insert(e.key(), e.rid());
                    list.add(e);
                }
                // Delete 1 entry from left leaf -> left leaf has 2*956 = 1912B (<2034B), right has 3*956 = 2868B;
                // right cannot donate without dropping to 1912B, and 1912+2868 = 4780B > 4068B -> stops cleanly!
                assertTrue(t2.delete(list.get(0).key(), list.get(0).rid()));
                t2.validateStructure();
                assertEquals(5, t2.scanAllEntries().size());
            }
        }
    }

    @Test
    void randomizedOperationsMatchReferenceTreeSetOracleAndPersistOnReopen() throws IOException {
        Path dbFile = tempDir.resolve("btree_oracle.db");
        TreeSet<IndexEntry> oracle = new TreeSet<>();
        Random rng = new Random(20261211L);
        int rootPageId;

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(8, dm)) {

            PageOwnership ownership = testOwnership();
            BPlusTree tree = BPlusTree.create(bpm, DataType.INT, ownership);

            for (int step = 0; step < 1200; step++) {
                int op = rng.nextInt(10);
                if (op < 6 || oracle.isEmpty()) {
                    int keyVal = rng.nextInt(250);
                    RID rid = new RID(rng.nextInt(5), rng.nextInt(100));
                    IndexKey key = IndexKey.of(Value.ofInt(keyVal));
                    IndexEntry entry = new IndexEntry(key, rid);
                    if (oracle.add(entry)) {
                        tree.insert(key, rid);
                    }
                } else if (op < 9) {
                    int pick = rng.nextInt(oracle.size());
                    IndexEntry target = oracle.stream().skip(pick).findFirst().orElseThrow();
                    assertTrue(oracle.remove(target));
                    assertTrue(tree.delete(target.key(), target.rid()));
                } else {
                    int low = rng.nextInt(260) - 5;
                    int high = low + rng.nextInt(40);
                    boolean lowInc = rng.nextBoolean();
                    boolean highInc = rng.nextBoolean();
                    IndexKey lowKey = IndexKey.of(Value.ofInt(low));
                    IndexKey highKey = IndexKey.of(Value.ofInt(high));

                    List<RID> actual = tree.rangeScan(new IndexRange(lowKey, lowInc, highKey, highInc));
                    List<RID> expected = oracle.stream()
                            .filter(e -> {
                                int cLow = e.key().compareTo(lowKey);
                                int cHigh = e.key().compareTo(highKey);
                                boolean okLow = lowInc ? cLow >= 0 : cLow > 0;
                                boolean okHigh = highInc ? cHigh <= 0 : cHigh < 0;
                                return okLow && okHigh;
                            })
                            .map(IndexEntry::rid)
                            .toList();
                    assertEquals(expected, actual);
                }

                if (step % 150 == 0) {
                    tree.validateStructure();
                }
            }

            tree.validateStructure();
            assertEquals(List.copyOf(oracle), tree.scanAllEntries());
            rootPageId = tree.getRootPageId();
            bpm.close();
        }

        // Reopen and verify persisted B+Tree matches oracle identically.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            PageOwnership ownership = testOwnership();
            BPlusTree reopened = BPlusTree.open(bpm, DataType.INT, rootPageId, ownership);
            assertEquals(List.copyOf(oracle), reopened.scanAllEntries());

            // Corrupt root magic -> fails open().
            Page root = bpm.fetchPage(rootPageId);
            root.lockWrite();
            try {
                root.asByteBuffer().putInt(0, 0xBAD0BEEF);
                root.markDirty();
            } finally {
                root.unlockWrite();
                bpm.unpinPage(rootPageId, false);
            }
            assertThrows(IllegalStateException.class, () -> BPlusTree.open(bpm, DataType.INT, rootPageId, testOwnership()));
        }
    }
}
