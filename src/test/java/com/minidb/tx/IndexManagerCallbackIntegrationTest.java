package com.minidb.tx;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.TableHeap;
import com.minidb.common.PageOwnership;
import com.minidb.index.BPlusTree;
import com.minidb.index.IndexManager;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexManagerCallbackIntegrationTest {

    @TempDir
    Path tempDir;

    private static Schema sampleSchema() {
        return new Schema(List.of(Column.notNull("id", DataType.INT)));
    }

    @Test
    void cleanCommitAppendFailureRollsBackProvisionalIndexWhileInDoubtFailStops() throws Exception {
        Path db = tempDir.resolve("idx_cb.db");
        Path wal = tempDir.resolve("idx_cb.wal");
        TxPageMutatorFixture.Ops ops = new TxPageMutatorFixture.Ops();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal, ops)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo tbl = catalog.createTable("t", sampleSchema());
            IndexManager idxMgr = IndexManager.open(catalog);

            // Case A: clean appendCommit IOException triggers rollback reconciler, discarding provisional index.
            Transaction txA = runtime.manager().begin(true);
            idxMgr.createIndex("idx_case_a", "t", 0);
            assertTrue(idxMgr.getIndex("idx_case_a").isPresent());

            ops.nextWriteFailure = new IOException("Clean commit append failure");
            assertThrows(IOException.class, () -> runtime.manager().commit(txA));
            assertEquals(TransactionState.ABORTED, txA.getState());
            assertFalse(runtime.manager().isFailStop());
            assertTrue(idxMgr.getIndex("idx_case_a").isEmpty());
            assertEquals(0, catalog.getIndexHeaderState().indexCatalogHeapFirstPageId());

            // Case B: IN_DOUBT commit flush failure skips both reconcilers, keeps locks, and fail-stops IndexManager.
            Transaction txB = runtime.manager().begin(true);
            idxMgr.createIndex("idx_in_doubt", "t", 0);
            ops.afterNextForce(() -> {
                throw new IllegalStateException("Flush failure after COMMIT append");
            });
            assertThrows(IllegalStateException.class, () -> runtime.manager().commit(txB));
            assertEquals(TransactionState.IN_DOUBT, txB.getState());
            assertTrue(runtime.manager().isFailStop());
            assertTrue(idxMgr.isUnusable());
            assertEquals(LockMode.EXCLUSIVE, runtime.manager().getLockManager()
                    .getHeldMode(txB.getId(), LockResource.CATALOG).orElse(null));
            assertEquals(LockMode.EXCLUSIVE, runtime.manager().getLockManager()
                    .getHeldMode(txB.getId(), LockResource.table(tbl.tableId())).orElse(null));
            assertThrows(IllegalStateException.class, () -> idxMgr.getIndex("idx_in_doubt"));

            pool.closeDiscardingDirtyOnFailStop();
        }
    }

    @Test
    void rollbackReconcilerFailureEntersAbortFailedFailStopAndRetainsLocks() throws Exception {
        Path db = tempDir.resolve("rb_fail.db");
        Path wal = tempDir.resolve("rb_fail.wal");

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo tbl = catalog.createTable("t", sampleSchema());
            IndexManager idxMgr = IndexManager.open(catalog);
            idxMgr.createIndex("idx_id", "t", 0);

            runtime.manager().addRollbackReconciler((tx, full) -> {
                throw new IOException("Injected rollback callback failure");
            });

            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, LockResource.table(tbl.tableId()));
            assertThrows(IOException.class, () -> runtime.manager().rollback(tx));

            assertEquals(TransactionState.ABORT_FAILED, tx.getState());
            assertTrue(runtime.manager().isFailStop());
            assertTrue(idxMgr.isUnusable());
            assertEquals(LockMode.EXCLUSIVE, runtime.manager().getLockManager()
                    .getHeldMode(tx.getId(), LockResource.table(tbl.tableId())).orElse(null));
            pool.closeDiscardingDirtyOnFailStop();
        }
    }

    @Test
    void bplusTreeFactoryCommitFailuresCleanOwnershipOnCaseAAndRetainOnInDoubt() throws Exception {
        Path db = tempDir.resolve("btree_factory_cb.db");
        Path wal = tempDir.resolve("btree_factory_cb.wal");
        TxPageMutatorFixture.Ops ops = new TxPageMutatorFixture.Ops();
        Set<Integer> claimed = new HashSet<>();
        PageOwnership ownership = new PageOwnership() {
            @Override
            public void claimPage(int pageId) {
                if (!claimed.add(pageId)) {
                    throw new IllegalStateException("Duplicate claim " + pageId);
                }
            }

            @Override
            public void releasePage(int pageId) {
                claimed.remove(pageId);
            }

            @Override
            public boolean ownsPage(int pageId) {
                return claimed.contains(pageId);
            }
        };

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal, ops)) {
            BufferPoolManager pool = BufferPoolManager.forBootstrap(4, dm, lm);
            pool.newPage();
            pool.unpinPage(0, false);
            pool.completeBootstrap();

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            // Case A clean appendCommit failure inside BPlusTree.create(ownedTx=true):
            // 0=BEGIN, 1=PAGE_ALLOCATE, 2=PAGE_WRITE, 3=COMMIT -> fail write #3 after page was allocated & claimed.
            ops.writesBeforeFailure = 3;
            ops.nextWriteFailure = new IOException("Clean commit append failure");
            assertThrows(IOException.class, () -> BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, LockResource.table(1), DirectTxPolicy.AUTO_COMMIT
            ));
            assertTrue(claimed.isEmpty(), "Clean Case A rollback must release factory root claim");
            assertFalse(runtime.manager().isFailStop());

            // IN_DOUBT flushTo failure on COMMIT inside BPlusTree.create(ownedTx=true):
            // arm afterNextForce right before write #3 (COMMIT), AFTER write #1 (PAGE_ALLOCATE) already forced.
            ops.beforeWrite(3, () -> ops.afterNextForce(() -> {
                throw new IllegalStateException("Flush failure after COMMIT append");
            }));
            assertThrows(IllegalStateException.class, () -> BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, LockResource.table(2), DirectTxPolicy.AUTO_COMMIT
            ));
            assertTrue(runtime.manager().isFailStop());
            assertEquals(1, claimed.size(), "IN_DOUBT factory failure must keep ownership claim");
            pool.closeDiscardingDirtyOnFailStop();
        }
    }
}
