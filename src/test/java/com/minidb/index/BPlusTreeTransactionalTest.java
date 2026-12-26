package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Value;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockManager;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.LogManager;
import com.minidb.tx.RecoveryManager;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.Transaction;
import com.minidb.tx.TxRuntime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BPlusTreeTransactionalTest {

    private static final LockResource TREE_RES_1 = LockResource.table(1);
    private static final LockResource TREE_RES_2 = LockResource.table(2);

    @TempDir
    Path tempDir;

    private static final class TrackingOwnership implements PageOwnership {
        final Set<Integer> claimed = new HashSet<>();

        @Override
        public synchronized void claimPage(int pageId) {
            if (!claimed.add(pageId)) {
                throw new IllegalStateException("Duplicate claim on page " + pageId);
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
    }

    @Test
    void staticRootGrowthAndContractionKeepRootPageIdAndRecoverCleanly() throws Exception {
        Path db = tempDir.resolve("static_root.db");
        Path wal = tempDir.resolve("static_root.wal");
        TrackingOwnership ownership = new TrackingOwnership();
        int initialRootId;

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            BPlusTree tree = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            initialRootId = tree.getRootPageId();

            // Grow beyond single leaf into 2-level internal root while rootPageId never changes.
            for (int i = 0; i < 450; i++) {
                tree.insert(IndexKey.of(Value.ofInt(i)), new RID(i / 20, i));
                assertEquals(initialRootId, tree.getRootPageId());
            }
            tree.validateStructure();

            Page root = pool.fetchPage(initialRootId);
            assertEquals(BPlusTreePage.PAGE_TYPE_INTERNAL, BPlusTreePage.readPageType(root, DataType.INT));
            pool.unpinPage(initialRootId, false);

            // Contract back down until single leaf root remains at initialRootId.
            for (int i = 0; i < 440; i++) {
                assertTrue(tree.delete(IndexKey.of(Value.ofInt(i)), new RID(i / 20, i)));
                assertEquals(initialRootId, tree.getRootPageId());
            }
            tree.validateStructure();

            Page contracted = pool.fetchPage(initialRootId);
            assertEquals(BPlusTreePage.PAGE_TYPE_LEAF, BPlusTreePage.readPageType(contracted, DataType.INT));
            pool.unpinPage(initialRootId, false);
            assertEquals(Set.of(initialRootId), ownership.claimed);
            assertEquals(10, tree.scanAllEntries().size());

            tree.close();
            pool.close();
        }

        // Crash-style recovery + reopen verifies standalone AUTO_COMMIT tree durability.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            RecoveryResult rec = RecoveryManager.recover(dm, pool, lm);
            assertTrue(rec.committedTransactions() > 0);
            TrackingOwnership reopenedOwnership = new TrackingOwnership();
            BPlusTree reopened = BPlusTree.open(
                    pool, DataType.INT, initialRootId, reopenedOwnership,
                    TxRuntime.create(lm, new LockManager(), pool, rec.nextTxnId()),
                    TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            assertEquals(10, reopened.scanAllEntries().size());
            reopened.validateStructure();
            reopened.close();
            pool.close();
        }
    }

    @Test
    void insertDeleteRollbackAndMultiRoundSavepointPreserveExactPageOwnership() throws Exception {
        Path db = tempDir.resolve("savepoint_ownership.db");
        Path wal = tempDir.resolve("savepoint_ownership.wal");
        TrackingOwnership ownership = new TrackingOwnership();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            BPlusTree tree = BPlusTree.create(
                    pool, DataType.VARCHAR, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            int rootId = tree.getRootPageId();

            // Populate committed baseline keys (multi-leaf internal tree).
            String pad = "x".repeat(400);
            for (int i = 0; i < 30; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("k%03d_%s", i * 2, pad))), new RID(0, i));
            }
            Set<Integer> baseOwnership = new HashSet<>(ownership.claimed);
            assertTrue(baseOwnership.size() >= 3);

            // Case A & B + Case D: explicit tx with pre-savepoint retire, post-savepoint allocate+retire, and repeat!
            Transaction tx = runtime.manager().begin(true);

            // Allocate pre-S1 pages, then retire pre-S1 pages before setting S1.
            String preS1Pad = "p".repeat(400);
            for (int i = 0; i < 15; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("a%03d_%s", i, preS1Pad))), new RID(5, i));
            }
            assertTrue(ownership.claimed.size() > baseOwnership.size());

            // Merge/retire before S1 by deleting lower keys.
            for (int i = 0; i < 12; i++) {
                assertTrue(tree.delete(IndexKey.of(Value.ofVarchar(String.format("k%03d_%s", i * 2, pad))), new RID(0, i)));
            }
            // Retired pages must still be claimed during active transaction!
            assertTrue(ownership.claimed.containsAll(baseOwnership));

            long s1 = tx.getLastLSN();
            Set<Integer> afterS1Baseline = new HashSet<>(ownership.claimed);
            int journalAtS1 = tree.getOwnershipJournalSize();
            assertTrue(journalAtS1 >= 2);

            // Allocate new pages after S1, then delete enough to retire one of them.
            for (int i = 0; i < 20; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("z%03d_%s", i, pad))), new RID(1, i));
            }
            Set<Integer> postS1Owned = new HashSet<>(ownership.claimed);
            assertTrue(postS1Owned.size() > afterS1Baseline.size());
            for (int i = 0; i < 15; i++) {
                assertTrue(tree.delete(IndexKey.of(Value.ofVarchar(String.format("z%03d_%s", i, pad))), new RID(1, i)));
            }

            // First rollbackTo(S1): post-S1 allocated pages released; pre-S1 allocated & retired pages remain claimed!
            runtime.manager().rollbackTo(tx, s1);
            assertEquals(afterS1Baseline, ownership.claimed);
            assertEquals(journalAtS1, tree.getOwnershipJournalSize());
            assertEquals(33, tree.scanAllEntries().size());
            tree.validateStructure();
            assertEquals(tx.getId().value(), tree.getActiveTxnId());

            // Perform another round of post-S1 inserts/splits and rollbackTo(S1) again (Case D).
            for (int i = 0; i < 20; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("m%03d_%s", i, pad))), new RID(2, i));
            }
            assertTrue(ownership.claimed.size() > afterS1Baseline.size());
            runtime.manager().rollbackTo(tx, s1);
            assertEquals(afterS1Baseline, ownership.claimed);
            assertEquals(journalAtS1, tree.getOwnershipJournalSize());
            assertEquals(33, tree.scanAllEntries().size());

            // Full rollback restores all 30 baseline keys and releases any tx-allocated pages.
            runtime.manager().rollback(tx);
            assertEquals(baseOwnership, ownership.claimed);
            assertEquals(30, tree.scanAllEntries().size());
            assertEquals(-1L, tree.getActiveTxnId());
            tree.validateStructure();

            // Rollback-to-beginning empties ownershipJournal yet MUST retain activeTxnId until commit/full-rollback.
            Transaction tx2 = runtime.manager().begin(true);
            long sBegin = tx2.getLastLSN();
            for (int i = 0; i < 15; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("b%03d_%s", i, pad))), new RID(3, i));
            }
            runtime.manager().rollbackTo(tx2, sBegin);
            assertEquals(0, tree.getOwnershipJournalSize());
            assertEquals(tx2.getId().value(), tree.getActiveTxnId());
            assertThrows(IllegalStateException.class, tree::close);

            // Subsequent mutation + commit after emptied journal succeeds cleanly.
            for (int i = 0; i < 8; i++) {
                assertTrue(tree.delete(IndexKey.of(Value.ofVarchar(String.format("k%03d_%s", i * 2, pad))), new RID(0, i)));
            }
            runtime.manager().commit(tx2);
            assertEquals(-1L, tree.getActiveTxnId());
            assertTrue(ownership.claimed.size() < baseOwnership.size() || ownership.claimed.contains(rootId));

            tree.close();
            assertThrows(IllegalStateException.class, tree::getRootPageId);
            assertThrows(IllegalStateException.class, () -> tree.search(IndexKey.of(Value.ofVarchar("a"))));
            assertThrows(IllegalStateException.class, () -> tree.rangeScan(new IndexRange(null, false, null, false)));
            assertThrows(IllegalStateException.class, tree::scanAllEntries);
            assertThrows(IllegalStateException.class, tree::validateStructure);
            assertThrows(IllegalStateException.class, () -> tree.insert(IndexKey.of(Value.ofVarchar("a")), new RID(0, 1)));
            assertThrows(IllegalStateException.class, () -> tree.delete(IndexKey.of(Value.ofVarchar("a")), new RID(0, 1)));
            tree.close(); // idempotent
            pool.close();
        }
    }

    @Test
    void multipleStandaloneTreesShareTransactionManagerSafely() throws Exception {
        Path db = tempDir.resolve("multi_tree.db");
        Path wal = tempDir.resolve("multi_tree.wal");
        TrackingOwnership ownership = new TrackingOwnership();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            BPlusTree tree1 = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            BPlusTree tree2 = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_2, DirectTxPolicy.AUTO_COMMIT
            );

            Transaction tx = runtime.manager().begin(true);
            for (int i = 0; i < 300; i++) {
                tree1.insert(IndexKey.of(Value.ofInt(i)), new RID(1, i));
                tree2.insert(IndexKey.of(Value.ofInt(i * 10)), new RID(2, i));
            }
            assertThrows(IllegalStateException.class, tree1::close);
            assertThrows(IllegalStateException.class, tree2::close);
            runtime.manager().commit(tx);

            assertEquals(300, tree1.scanAllEntries().size());
            assertEquals(300, tree2.scanAllEntries().size());

            // Uncommitted deletes in both trees roll back cleanly without cross-tree interference.
            Transaction tx2 = runtime.manager().begin(true);
            for (int i = 0; i < 200; i++) {
                assertTrue(tree1.delete(IndexKey.of(Value.ofInt(i)), new RID(1, i)));
                assertTrue(tree2.delete(IndexKey.of(Value.ofInt(i * 10)), new RID(2, i)));
            }
            runtime.manager().rollback(tx2);

            assertEquals(300, tree1.scanAllEntries().size());
            assertEquals(300, tree2.scanAllEntries().size());
            tree1.validateStructure();
            tree2.validateStructure();

            tree1.close();
            tree2.close();
            pool.close();
        }
    }

    @Test
    void rollbackAllocationReachabilitySafeguardFailStopsWithoutReleasingPageOwnership() throws Exception {
        Path db = tempDir.resolve("reachability_safeguard.db");
        Path wal = tempDir.resolve("reachability_safeguard.wal");
        TrackingOwnership ownership = new TrackingOwnership();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            BPlusTree tree = BPlusTree.create(
                    pool, DataType.VARCHAR, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );

            Transaction tx = runtime.manager().begin(true);
            long beforeSplitSavepoint = tx.getLastLSN();
            String pad = "v".repeat(450);
            for (int i = 0; i < 15; i++) {
                tree.insert(IndexKey.of(Value.ofVarchar(String.format("s%02d_%s", i, pad))), new RID(0, i));
            }
            Set<Integer> expectedOwnership = new HashSet<>(ownership.claimed);
            assertTrue(expectedOwnership.size() >= 3);

            // Simulate mismatch where WAL was not undone back to beforeSplitSavepoint while allocated children stay reachable.
            assertThrows(IllegalStateException.class,
                    () -> tree.reconcileAfterRollback(tx, false, beforeSplitSavepoint));
            assertTrue(tree.isUnusable());
            // Ownership must NOT be released when rolled-back allocated pages remain reachable.
            assertEquals(expectedOwnership, ownership.claimed);

            assertThrows(IllegalStateException.class, () -> runtime.manager().rollback(tx));
            assertTrue(runtime.manager().isFailStop());
            assertEquals(LockMode.EXCLUSIVE,
                    runtime.manager().getLockManager().getHeldMode(tx.getId(), TREE_RES_1).orElse(null));
            pool.closeDiscardingDirtyOnFailStop();
        }
    }

    @Test
    void crashBeforeAndAfterCommitRecoveryMatchesExpectedEntries() throws Exception {
        Path db = tempDir.resolve("btree_crash.db");
        Path wal = tempDir.resolve("btree_crash.wal");
        Path crashDb = tempDir.resolve("btree_crash_copy.db");
        Path crashWal = tempDir.resolve("btree_crash_copy.wal");
        TrackingOwnership ownership = new TrackingOwnership();
        int rootId;

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            BPlusTree tree = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            rootId = tree.getRootPageId();

            Transaction committedTx = runtime.manager().begin(true);
            for (int i = 0; i < 250; i++) {
                tree.insert(IndexKey.of(Value.ofInt(i)), new RID(0, i));
            }
            runtime.manager().commit(committedTx);

            // Uncommitted split/deletes in flight at crash time (dirty pool NOT flushed).
            Transaction uncommittedTx = runtime.manager().begin(true);
            for (int i = 250; i < 450; i++) {
                tree.insert(IndexKey.of(Value.ofInt(i)), new RID(0, i));
            }
            Files.copy(db, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(wal, crashWal, StandardCopyOption.REPLACE_EXISTING);
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (DiskManager dm = new DiskManager(crashDb);
             LogManager lm = LogManager.open(crashWal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, recovered.rolledBackTransactions());

            TrackingOwnership reopenedOwnership = new TrackingOwnership();
            BPlusTree reopened = BPlusTree.open(
                    pool, DataType.INT, rootId, reopenedOwnership,
                    TxRuntime.create(lm, new LockManager(), pool, recovered.nextTxnId()),
                    TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            reopened.validateStructure();
            List<IndexEntry> all = reopened.scanAllEntries();
            assertEquals(250, all.size());
            assertEquals(0, all.getFirst().key().toValue().asInt());
            assertEquals(249, all.getLast().key().toValue().asInt());
            reopened.close();
            pool.close();
        }
    }

    @Test
    void explicitTransactionFullRollbackAfterCreateReleasesPagesAndMarksTreeUnusable() throws Exception {
        Path db = tempDir.resolve("create_full_rollback.db");
        Path wal = tempDir.resolve("create_full_rollback.wal");
        TrackingOwnership ownership = new TrackingOwnership();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            var tx = runtime.manager().begin(true);
            BPlusTree created = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            for (int i = 0; i < 300; i++) {
                created.insert(IndexKey.of(Value.ofInt(i)), new RID(0, i));
            }
            assertTrue(ownership.claimed.size() > 1);

            runtime.manager().rollback(tx);
            assertTrue(ownership.claimed.isEmpty());
            assertTrue(created.isUnusable());
            assertFalse(runtime.manager().isFailStop());
            assertEquals(-1L, created.getActiveTxnId());
            assertThrows(IllegalStateException.class, created::getRootPageId);
            assertThrows(IllegalStateException.class, () -> created.search(IndexKey.of(Value.ofInt(1))));
            assertThrows(IllegalStateException.class, created::scanAllEntries);
            assertThrows(IllegalStateException.class, created::validateStructure);
            assertThrows(IllegalStateException.class, () -> created.insert(IndexKey.of(Value.ofInt(1)), new RID(0, 1)));
            assertThrows(IllegalStateException.class, () -> created.delete(IndexKey.of(Value.ofInt(1)), new RID(0, 1)));
            created.close();

            // A subsequent tree can be created and committed cleanly on the same runtime.
            BPlusTree fresh = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            fresh.insert(IndexKey.of(Value.ofInt(7)), new RID(0, 7));
            assertEquals(1, fresh.scanAllEntries().size());
            fresh.close();
            pool.close();
        }
    }

    @Test
    void explicitTransactionRollbackToBeforeAndAfterCreateHandlesSavepointsSafely() throws Exception {
        Path db = tempDir.resolve("create_savepoint_rollback.db");
        Path wal = tempDir.resolve("create_savepoint_rollback.wal");
        TrackingOwnership ownership = new TrackingOwnership();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            BPlusTree existingTree = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_2, DirectTxPolicy.AUTO_COMMIT
            );

            var tx = runtime.manager().begin(true);
            existingTree.insert(IndexKey.of(Value.ofInt(1)), new RID(1, 1));
            long beforeCreate = tx.getLastLSN();

            BPlusTree newTree = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            int newRootId = newTree.getRootPageId();
            long afterCreate = tx.getLastLSN();
            for (int i = 0; i < 250; i++) {
                newTree.insert(IndexKey.of(Value.ofInt(i)), new RID(0, i));
            }

            // 1. Roll back to post-create savepoint: newTree stays valid, retains activeTxnId, restores single leaf.
            runtime.manager().rollbackTo(tx, afterCreate);
            assertFalse(newTree.isUnusable());
            assertEquals(tx.getId().value(), newTree.getActiveTxnId());
            assertTrue(newTree.scanAllEntries().isEmpty());
            newTree.validateStructure();
            newTree.insert(IndexKey.of(Value.ofInt(42)), new RID(0, 42));
            assertEquals(1, newTree.scanAllEntries().size());

            // 2. Roll back to pre-create savepoint: newTree creation undone cleanly; existingTree & tx stay healthy.
            runtime.manager().rollbackTo(tx, beforeCreate);
            assertTrue(newTree.isUnusable());
            assertEquals(-1L, newTree.getActiveTxnId());
            assertFalse(runtime.manager().isFailStop());
            assertFalse(ownership.ownsPage(newRootId));
            assertThrows(IllegalStateException.class, newTree::getRootPageId);
            assertThrows(IllegalStateException.class, () -> newTree.search(IndexKey.of(Value.ofInt(42))));
            assertThrows(IllegalStateException.class, () -> newTree.insert(IndexKey.of(Value.ofInt(42)), new RID(0, 42)));
            assertThrows(IllegalStateException.class, () -> newTree.delete(IndexKey.of(Value.ofInt(42)), new RID(0, 42)));
            newTree.close();

            // Safeguard check on still-initialized tree: rolling back a fresh tree before WAL undo fail-stops without releasing.
            BPlusTree guarded = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            int guardedRoot = guarded.getRootPageId();
            assertTrue(ownership.ownsPage(guardedRoot));
            assertThrows(IllegalStateException.class, () -> guarded.reconcileAfterRollback(tx, false, beforeCreate));
            assertTrue(guarded.isUnusable());
            assertTrue(ownership.ownsPage(guardedRoot));

            // Fail-stopped rollback retains locks.
            assertThrows(IllegalStateException.class, () -> runtime.manager().rollback(tx));
            assertTrue(runtime.manager().isFailStop());
            assertEquals(LockMode.EXCLUSIVE,
                    runtime.manager().getLockManager().getHeldMode(tx.getId(), TREE_RES_1).orElse(null));
            pool.closeDiscardingDirtyOnFailStop();
        }

        // Verify a second clean tx after rollbackTo(beforeCreate) commits existingTree without newTree interfering.
        Path db2 = tempDir.resolve("create_savepoint_commit.db");
        Path wal2 = tempDir.resolve("create_savepoint_commit.wal");
        TrackingOwnership own2 = new TrackingOwnership();
        try (DiskManager dm = new DiskManager(db2);
             LogManager lm = LogManager.open(wal2)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            BPlusTree existing = BPlusTree.create(
                    pool, DataType.INT, own2, runtime, TREE_RES_2, DirectTxPolicy.AUTO_COMMIT
            );
            var tx = runtime.manager().begin(true);
            existing.insert(IndexKey.of(Value.ofInt(10)), new RID(2, 10));
            long beforeCreate = tx.getLastLSN();
            BPlusTree temp = BPlusTree.create(
                    pool, DataType.INT, own2, runtime, TREE_RES_1, DirectTxPolicy.AUTO_COMMIT
            );
            int droppedRoot = temp.getRootPageId();
            temp.insert(IndexKey.of(Value.ofInt(99)), new RID(0, 99));

            runtime.manager().rollbackTo(tx, beforeCreate);
            assertFalse(own2.ownsPage(droppedRoot));
            assertTrue(temp.isUnusable());
            temp.close();

            runtime.manager().commit(tx);
            assertFalse(runtime.manager().isFailStop());
            assertEquals(1, existing.scanAllEntries().size());
            assertEquals(Set.of(existing.getRootPageId()), own2.claimed);
            existing.close();
            pool.close();
        }
    }
}
