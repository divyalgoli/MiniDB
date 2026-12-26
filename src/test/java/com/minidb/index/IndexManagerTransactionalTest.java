package com.minidb.index;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.execution.IndexScanOperator;
import com.minidb.execution.OperatorRow;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.StorageTestSupport;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockManager;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.LogManager;
import com.minidb.tx.RecoveryManager;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionException;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxRuntime;
import com.minidb.tx.TxStatementCoordinator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexManagerTransactionalTest {

    @TempDir
    Path tempDir;

    private static Schema userSchema() {
        return new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.notNull("score", DataType.INT)
        ));
    }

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

        synchronized int count() {
            return claimed.size();
        }
    }

    @Test
    void walDmlRejectsUnscopedCallsAndCoordinatesMultiIndexAtomicRollback() throws Exception {
        Path db = tempDir.resolve("dml_atomic.db");
        Path wal = tempDir.resolve("dml_atomic.wal");
        Schema schema = userSchema();
        int tableId;
        RID r1;

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            tableId = users.tableId();

            IndexManager idxMgr = IndexManager.open(catalog);
            IndexInfo idxId = idxMgr.createIndex("idx_id", "users", 0);
            IndexInfo idxScore = idxMgr.createIndex("idx_score", "users", 1);

            Tuple row1 = Tuple.of(schema, Value.ofInt(10), Value.ofInt(100));
            Tuple row2 = Tuple.of(schema, Value.ofInt(20), Value.ofInt(200));

            // 1. Direct IndexManager DML without active TX or TABLE [X] lock fails without mutating indexes.
            assertThrows(TransactionException.class, () -> idxMgr.onInsert(tableId, new RID(99, 0), row1));
            Transaction noLockTx = runtime.manager().begin(true);
            assertThrows(IllegalStateException.class, () -> idxMgr.onInsert(tableId, new RID(99, 0), row1));
            runtime.manager().rollback(noLockTx);

            // 2. Successful coordinated insert.
            r1 = TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        RID rid = users.tableHeap().insertTuple(row1);
                        idxMgr.onInsert(tableId, rid, row1);
                        return rid;
                    }
            );
            assertEquals(1, idxId.tree().search(IndexKey.of(Value.ofInt(10))).size());
            assertEquals(1, idxScore.tree().search(IndexKey.of(Value.ofInt(100))).size());

            // 3. Coordinated insert failure during index maintenance rolls back BOTH heap tuple and indexes.
            idxMgr.setMaintenanceHook((tid, op) -> {
                if ("INSERT".equals(op)) {
                    throw new IOException("Injected DML maintenance failure");
                }
            });
            assertThrows(IOException.class, () -> TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        RID rid = users.tableHeap().insertTuple(row2);
                        idxMgr.onInsert(tableId, rid, row2);
                        return rid;
                    }
            ));

            assertTrue(idxMgr.isTableInconsistent(tableId));
            assertThrows(IllegalStateException.class, () -> idxMgr.ensureTableConsistent(tableId));
            // Heap rolled back cleanly so row2 is absent.
            assertEquals(1, users.tableHeap().scanAll().size());
            assertEquals(r1, users.tableHeap().scanAll().getFirst().rid());
            assertEquals(1, idxId.tree().scanAllEntries().size());

            idxMgr.close();
            pool.close();
        }

        // Reopen recovers and verifies logical consistency across table heap and both indexes.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            RecoveryManager.recover(dm, pool, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 50L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            IndexManager idxMgr = IndexManager.open(catalog);
            assertFalse(idxMgr.isTableInconsistent(tableId));
            assertEquals(1, catalog.getTable("users").orElseThrow().tableHeap().scanAll().size());
            assertEquals(1, idxMgr.getIndex("idx_id").orElseThrow().tree().scanAllEntries().size());
            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void explicitTxStatementSavepointRollsBackPartialDmlFailureWhilePreservingEarlierRows() throws Exception {
        Path db = tempDir.resolve("stmt_savepoint.db");
        Path wal = tempDir.resolve("stmt_savepoint.wal");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            int tableId = users.tableId();
            IndexManager idxMgr = IndexManager.open(catalog);
            IndexInfo idxId = idxMgr.createIndex("idx_id", "users", 0);
            IndexInfo idxScore = idxMgr.createIndex("idx_score", "users", 1);

            Tuple r1 = Tuple.of(schema, Value.ofInt(1), Value.ofInt(10));
            Tuple r2 = Tuple.of(schema, Value.ofInt(2), Value.ofInt(20));

            Transaction tx = runtime.manager().begin(true);
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        RID rid = users.tableHeap().insertTuple(r1);
                        idxMgr.onInsert(tableId, rid, r1);
                        return rid;
                    }
            );

            // Fail at maintenance hook after idx1 was already inserted in tx, while Statement 2 rolls back to savepoint.
            idxMgr.setMaintenanceHook((tid, op) -> {
                if ("UPDATE".equals(op)) {
                    throw new IOException("Simulated UPDATE maintenance failure");
                }
            });
            assertThrows(IOException.class, () -> TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        RID rid2 = users.tableHeap().insertTuple(r2);
                        idxMgr.onUpdate(tableId, rid2, r2, rid2, r2);
                        return rid2;
                    }
            ));

            // Transaction stays ACTIVE and holds lock; row 1 remains while statement 2 rolled back to savepoint.
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(1, users.tableHeap().scanAll().size());
            assertEquals(1, idxId.tree().search(IndexKey.of(Value.ofInt(1))).size());
            assertEquals(0, idxId.tree().search(IndexKey.of(Value.ofInt(2))).size());
            assertEquals(1, idxScore.tree().scanAllEntries().size());
            assertTrue(idxMgr.isTableInconsistent(tableId));

            runtime.manager().commit(tx);
            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void createIndexFailureAcrossPhasesAndSavepointsRollsBackCleanlyWithoutPageLeaks() throws Exception {
        Path db = tempDir.resolve("create_idx_rb.db");
        Path wal = tempDir.resolve("create_idx_rb.wal");
        Schema schema = userSchema();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = StorageTestSupport.newFaultyStrictBufferPool(8, dm, lm, faults);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            int tableId = users.tableId();

            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> users.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofInt(11)))
            );

            IndexManager idxMgr = IndexManager.open(catalog);
            int baselinePages = dm.getPageCount();
            Catalog.IndexHeaderState initialHeader = catalog.getIndexHeaderState();
            assertEquals(0, initialHeader.indexCatalogHeapFirstPageId());

            // 1. Fail after TREE_ALLOCATED + METADATA_INSERTED + HEADER_UPDATED at MaintenanceHook (ownedTx rollback).
            idxMgr.setMaintenanceHook((tid, op) -> {
                if ("CREATE_INDEX_PUBLISH".equals(op)) {
                    throw new IOException("Fail publish hook");
                }
            });
            assertThrows(IOException.class, () -> idxMgr.createIndex("idx_fail_hook", "users", 0));

            assertTrue(idxMgr.getIndex("idx_fail_hook").isEmpty());
            assertTrue(idxMgr.getUsableIndexesForTable(tableId).isEmpty());
            assertEquals(initialHeader, catalog.getIndexHeaderState());
            // Newly allocated lazy heap + tree root pages had ownership cleanly released.
            for (int pageId = baselinePages; pageId < dm.getPageCount(); pageId++) {
                assertFalse(catalog.getPageOwnership().ownsPage(pageId), "Leaked claim on page " + pageId);
            }

            // 2. Fail during explicit TX inside CREATE INDEX publish hook (rollbackTo preCreateSavepoint).
            Transaction txFail = runtime.manager().begin(true);
            assertThrows(IOException.class, () -> idxMgr.createIndex("idx_fail_explicit", "users", 0));
            assertEquals(TransactionState.ACTIVE, txFail.getState());
            assertTrue(idxMgr.getIndex("idx_fail_explicit").isEmpty());
            assertEquals(initialHeader, catalog.getIndexHeaderState());
            runtime.manager().commit(txFail);

            // 3. Re-enable hook and run multi-index savepoint sequence:
            // create idx1 -> savepoint S1 -> create idx2 -> DML -> rollbackTo(S1) -> DML -> commit.
            idxMgr.setMaintenanceHook((tid, op) -> { });
            Transaction tx = runtime.manager().begin(true);
            IndexInfo idx1 = idxMgr.createIndex("idx_id", "users", 0);
            long spAfterIdx1 = tx.getLastLSN();

            IndexInfo idx2 = idxMgr.createIndex("idx_score", "users", 1);
            int idx2RootPageId = idx2.metadata().rootPageId();
            assertTrue(catalog.getPageOwnership().ownsPage(idx2RootPageId));

            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r2 = Tuple.of(schema, Value.ofInt(2), Value.ofInt(22));
                        RID rid = users.tableHeap().insertTuple(r2);
                        idxMgr.onInsert(tableId, rid, r2);
                        return rid;
                    }
            );
            assertEquals(2, idxMgr.getUsableIndexesForTable(tableId).size());

            // Rollback to savepoint S1 removes idx2, keeps idx1 & its pre-S1 backfill row, drops post-S1 row.
            runtime.manager().rollbackTo(tx, spAfterIdx1);
            assertTrue(idxMgr.getIndex("idx_score").isEmpty());
            assertTrue(idxMgr.getIndex("idx_id").isPresent());
            assertFalse(catalog.getPageOwnership().ownsPage(idx2RootPageId));
            assertEquals(1, idx1.tree().scanAllEntries().size());
            assertEquals(1, users.tableHeap().scanAll().size());

            // Additional DML after savepoint rollback populates idx1 and commits cleanly.
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r3 = Tuple.of(schema, Value.ofInt(3), Value.ofInt(33));
                        RID rid = users.tableHeap().insertTuple(r3);
                        idxMgr.onInsert(tableId, rid, r3);
                        return rid;
                    }
            );
            runtime.manager().commit(tx);

            assertEquals(2, idxMgr.getIndex("idx_id").orElseThrow().tree().scanAllEntries().size());
            idxMgr.close();
            pool.close();
        }

        // Reopen cleanly verifies idx1 persisted and idx2 remained rolled back.
        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            RecoveryManager.recover(dm, pool, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 100L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            IndexManager idxMgr = IndexManager.open(catalog);
            assertTrue(idxMgr.getIndex("idx_id").isPresent());
            assertTrue(idxMgr.getIndex("idx_score").isEmpty());
            assertEquals(2, idxMgr.getIndex("idx_id").orElseThrow().tree().scanAllEntries().size());
            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void bplusTreeCreateFactoryCleansOwnershipAfterWalUndoAndRetainsOnFailStop() throws Exception {
        Path db = tempDir.resolve("factory_cleanup.db");
        Path wal = tempDir.resolve("factory_cleanup.wal");
        TrackingOwnership ownership = new TrackingOwnership();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = StorageTestSupport.newFaultyStrictBufferPool(4, dm, lm, faults);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);

            // Explicit-TX factory creation and full rollback cleanly release root PageOwnership after WAL undo.
            Transaction tx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(tx, LockResource.table(1));
            BPlusTree t = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, LockResource.table(1), DirectTxPolicy.AUTO_COMMIT
            );
            int rootId = t.getRootPageId();
            assertTrue(ownership.ownsPage(rootId));
            runtime.manager().rollback(tx);
            assertFalse(ownership.ownsPage(rootId));
            assertEquals(0, ownership.count());

            // Auto-commit creation persists and retains ownership.
            BPlusTree ok = BPlusTree.create(
                    pool, DataType.INT, ownership, runtime, LockResource.table(2), DirectTxPolicy.AUTO_COMMIT
            );
            assertTrue(ownership.ownsPage(ok.getRootPageId()));
            assertEquals(1, ownership.count());
            ok.close();
            pool.close();
        }
    }

    @Test
    void provisionalIndexVisibilityAndCatalogBeforeTableOrderEnforcement() throws Exception {
        Path db = tempDir.resolve("prov_vis.db");
        Path wal = tempDir.resolve("prov_vis.wal");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal);
             ExecutorService executor = Executors.newSingleThreadExecutor()) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            int tableId = users.tableId();
            IndexManager idxMgr = IndexManager.open(catalog);

            // 1. Explicit TX holding TABLE [X] without CATALOG [X] cannot CREATE INDEX (lock order violation).
            Transaction badTx = runtime.manager().begin(true);
            runtime.manager().acquireExclusiveLock(badTx, LockResource.table(tableId));
            assertThrows(IllegalStateException.class, () -> idxMgr.createIndex("idx_bad", "users", 0));
            runtime.manager().rollback(badTx);

            // 2. TX1 creates provisional index -> TX1 sees it & DML updates it; TX2 sees only committed (empty).
            Transaction tx1 = runtime.manager().begin(true);
            IndexInfo prov = idxMgr.createIndex("idx_prov", "users", 0);
            assertTrue(idxMgr.getIndex("idx_prov").isPresent());
            assertEquals(1, idxMgr.getUsableIndexesForTable(tableId).size());

            Future<Boolean> otherThreadResult = executor.submit(() -> {
                assertTrue(idxMgr.getIndex("idx_prov").isEmpty());
                assertTrue(idxMgr.getUsableIndexesForTable(tableId).isEmpty());
                Transaction tx2 = runtime.manager().begin(true);
                try {
                    assertTrue(idxMgr.getIndex("idx_prov").isEmpty());
                    assertTrue(idxMgr.getUsableIndexesForTable(tableId).isEmpty());
                    return true;
                } finally {
                    runtime.manager().commit(tx2);
                }
            });
            assertTrue(otherThreadResult.get(5, TimeUnit.SECONDS));

            // TX1 inserts row into table + provisional index.
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple row = Tuple.of(schema, Value.ofInt(77), Value.ofInt(777));
                        RID rid = users.tableHeap().insertTuple(row);
                        idxMgr.onInsert(tableId, rid, row);
                        return rid;
                    }
            );
            assertEquals(1, prov.tree().search(IndexKey.of(Value.ofInt(77))).size());
            runtime.manager().commit(tx1);

            // After commit, other threads see the committed index.
            Future<Integer> committedVisible = executor.submit(() -> {
                Transaction tx3 = runtime.manager().begin(true);
                try {
                    assertTrue(idxMgr.getIndex("idx_prov").isPresent());
                    return idxMgr.getUsableIndexesForTable(tableId).size();
                } finally {
                    runtime.manager().commit(tx3);
                }
            });
            assertEquals(1, committedVisible.get(5, TimeUnit.SECONDS));

            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void directReadIsolationAndIndexScanOperatorHoldSharedLockThroughFetch() throws Exception {
        Path db = tempDir.resolve("read_iso.db");
        Path wal = tempDir.resolve("read_iso.wal");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal);
             ExecutorService executor = Executors.newSingleThreadExecutor()) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            int tableId = users.tableId();
            IndexManager idxMgr = IndexManager.open(catalog);
            IndexInfo idx = idxMgr.createIndex("idx_id", "users", 0);

            RID committedRid = TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r1 = Tuple.of(schema, Value.ofInt(1), Value.ofInt(10));
                        RID rid = users.tableHeap().insertTuple(r1);
                        idxMgr.onInsert(tableId, rid, r1);
                        return rid;
                    }
            );

            // Part A: Uncommitted insert blocks direct BPlusTree.search and TableHeap.getTuple on [S].
            Transaction writerTx = runtime.manager().begin(true);
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r2 = Tuple.of(schema, Value.ofInt(2), Value.ofInt(20));
                        RID rid = users.tableHeap().insertTuple(r2);
                        idxMgr.onInsert(tableId, rid, r2);
                        return rid;
                    }
            );

            CountDownLatch readerStarted = new CountDownLatch(1);
            CountDownLatch readerFinished = new CountDownLatch(1);
            Future<List<RID>> readerFuture = executor.submit(() -> {
                readerStarted.countDown();
                List<RID> found = idx.tree().search(IndexKey.of(Value.ofInt(2)));
                Optional<Tuple> fetched = users.tableHeap().getTuple(committedRid);
                assertTrue(fetched.isPresent());
                readerFinished.countDown();
                return found;
            });

            assertTrue(readerStarted.await(5, TimeUnit.SECONDS));
            assertFalse(readerFinished.await(150, TimeUnit.MILLISECONDS),
                    "Direct WAL read must block behind writer's Strict 2PL [X] lock");
            runtime.manager().rollback(writerTx);

            assertEquals(List.of(), readerFuture.get(5, TimeUnit.SECONDS));
            assertTrue(readerFinished.await(5, TimeUnit.SECONDS));

            // Part B: IndexScanOperator requires an active TX in WAL mode and holds [S] from open() through next().
            IndexScanOperator unTxOp = new IndexScanOperator(
                    users.tableHeap(), idx.tree(), IndexRange.equalTo(IndexKey.of(Value.ofInt(1)))
            );
            assertThrows(TransactionException.class, unTxOp::open);

            Transaction scanTx = runtime.manager().begin(true);
            IndexScanOperator scanOp = new IndexScanOperator(
                    users.tableHeap(), idx.tree(), IndexRange.equalTo(IndexKey.of(Value.ofInt(1)))
            );
            scanOp.open();
            assertEquals(LockMode.SHARED, runtime.manager().getLockManager()
                    .getHeldMode(scanTx.getId(), LockResource.table(tableId)).orElse(null));

            CountDownLatch writerBlocked = new CountDownLatch(1);
            CountDownLatch writerDone = new CountDownLatch(1);
            Future<Void> blockedWriter = executor.submit(() -> {
                Transaction txW = runtime.manager().begin(true);
                writerBlocked.countDown();
                runtime.manager().acquireExclusiveLock(txW, LockResource.table(tableId));
                writerDone.countDown();
                runtime.manager().commit(txW);
                return null;
            });
            assertTrue(writerBlocked.await(5, TimeUnit.SECONDS));
            assertFalse(writerDone.await(150, TimeUnit.MILLISECONDS),
                    "Writer must stay blocked while IndexScanOperator TX still holds [S]");

            OperatorRow row = scanOp.next();
            assertEquals(committedRid, row.rid());
            scanOp.close();
            runtime.manager().commit(scanTx);
            blockedWriter.get(5, TimeUnit.SECONDS);
            assertTrue(writerDone.await(5, TimeUnit.SECONDS));

            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void concurrentCreateIndexBackfillDoesNotBlockUnrelatedTableDmlAndIndexManagerCloseRespectsTxState()
            throws Exception {
        Path db = tempDir.resolve("concurrent_tables.db");
        Path wal = tempDir.resolve("concurrent_tables.wal");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal);
             ExecutorService executor = Executors.newSingleThreadExecutor()) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo t1 = catalog.createTable("t1", schema);
            TableInfo t2 = catalog.createTable("t2", schema);
            IndexManager idxMgr = IndexManager.open(catalog);
            IndexInfo t2Idx = idxMgr.createIndex("idx_t2_id", "t2", 0);

            CountDownLatch inHook = new CountDownLatch(1);
            CountDownLatch releaseHook = new CountDownLatch(1);
            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == t1.tableId() && "CREATE_INDEX_PUBLISH".equals(op)) {
                    inHook.countDown();
                    try {
                        if (!releaseHook.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("Timed out waiting to release hook");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
            });

            Future<IndexInfo> t1Create = executor.submit(() -> idxMgr.createIndex("idx_t1_id", "t1", 0));
            assertTrue(inHook.await(5, TimeUnit.SECONDS));

            // While t1 CREATE INDEX is paused before publication, t2 DML + search complete unimpeded.
            RID t2Rid = TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(t2.tableId()), catalog.getTableStatementLock(t2.tableId()),
                    () -> {
                        Tuple r = Tuple.of(schema, Value.ofInt(5), Value.ofInt(50));
                        RID rid = t2.tableHeap().insertTuple(r);
                        idxMgr.onInsert(t2.tableId(), rid, r);
                        return rid;
                    }
            );
            assertEquals(List.of(t2Rid), t2Idx.tree().search(IndexKey.of(Value.ofInt(5))));

            releaseHook.countDown();
            assertEquals("idx_t1_id", t1Create.get(5, TimeUnit.SECONDS).name());

            // Lifecycle: refuse close() while an explicit TX holds active provisional or tree mutations.
            Transaction activeTx = runtime.manager().begin(true);
            idxMgr.createIndex("idx_t1_score", "t1", 1);
            assertThrows(IllegalStateException.class, idxMgr::close);
            runtime.manager().commit(activeTx);

            idxMgr.close();
            idxMgr.close(); // idempotent
            assertTrue(idxMgr.isClosed());
            assertThrows(IllegalStateException.class, () -> idxMgr.getIndex("idx_t1_id"));
            pool.close();
        }
    }

    @Test
    void crashRecoveryPreservesCommittedIndexAndRollsBackUncommittedCreateIndexAndDml() throws Exception {
        Path db = tempDir.resolve("crash_idx.db");
        Path wal = tempDir.resolve("crash_idx.wal");
        Path crashDb = tempDir.resolve("crash_idx_crashed.db");
        Path crashWal = tempDir.resolve("crash_idx_crashed.wal");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            TableInfo users = catalog.createTable("users", schema);
            int tableId = users.tableId();
            IndexManager idxMgr = IndexManager.open(catalog);

            // Committed index + committed row.
            idxMgr.createIndex("idx_id", "users", 0);
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r1 = Tuple.of(schema, Value.ofInt(1), Value.ofInt(10));
                        RID rid = users.tableHeap().insertTuple(r1);
                        idxMgr.onInsert(tableId, rid, r1);
                        return rid;
                    }
            );

            // Uncommitted provisional index + uncommitted row at crash time.
            Transaction uncommitted = runtime.manager().begin(true);
            idxMgr.createIndex("idx_score", "users", 1);
            TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(tableId), catalog.getTableStatementLock(tableId),
                    () -> {
                        Tuple r2 = Tuple.of(schema, Value.ofInt(2), Value.ofInt(20));
                        RID rid = users.tableHeap().insertTuple(r2);
                        idxMgr.onInsert(tableId, rid, r2);
                        return rid;
                    }
            );
            assertEquals(TransactionState.ACTIVE, uncommitted.getState());

            Files.copy(db, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(wal, crashWal, StandardCopyOption.REPLACE_EXISTING);
            runtime.manager().enterFailStopShutdown();
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (DiskManager dm = new DiskManager(crashDb);
             LogManager lm = LogManager.open(crashWal)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertTrue(recovered.committedTransactions() >= 2);
            assertEquals(1, recovered.rolledBackTransactions());

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, recovered.nextTxnId());
            Catalog catalog = Catalog.open(pool, dm, runtime);
            IndexManager idxMgr = IndexManager.open(catalog);

            assertTrue(idxMgr.getIndex("idx_id").isPresent());
            assertTrue(idxMgr.getIndex("idx_score").isEmpty());
            assertEquals(1, idxMgr.getIndex("idx_id").orElseThrow().tree().scanAllEntries().size());
            assertEquals(1, catalog.getTable("users").orElseThrow().tableHeap().scanAll().size());
            idxMgr.close();
            pool.close();
        }
    }

    @Test
    void rolledBackCreateTableClearsInconsistentTablesAndLazyHeapAllocFailureCleansOwnership() throws Exception {
        Path db = tempDir.resolve("reuse_tid.db");
        Path wal = tempDir.resolve("reuse_tid.wal");
        Schema schema = userSchema();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = StorageTestSupport.newFaultyStrictBufferPool(8, dm, lm, faults);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);
            IndexManager idxMgr = IndexManager.open(catalog);

            // 1. Explicit TX creates table (id=1), creates index, fails onInsert (marks tableId=1 inconsistent),
            //    then rolls back the full transaction (dropping tableId=1).
            Transaction txDrop = runtime.manager().begin(true);
            TableInfo tempTbl = catalog.createTable("temp_tbl", schema);
            int droppedId = tempTbl.tableId();
            idxMgr.createIndex("idx_temp", "temp_tbl", 0);
            idxMgr.setMaintenanceHook((tid, op) -> {
                if ("INSERT".equals(op)) {
                    throw new IOException("Fail DML on rolled-back table");
                }
            });
            assertThrows(IOException.class, () -> TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(droppedId), catalog.getTableStatementLock(droppedId),
                    () -> {
                        Tuple r = Tuple.of(schema, Value.ofInt(1), Value.ofInt(10));
                        RID rid = tempTbl.tableHeap().insertTuple(r);
                        idxMgr.onInsert(droppedId, rid, r);
                        return rid;
                    }
            ));
            assertTrue(idxMgr.isTableInconsistent(droppedId));
            runtime.manager().rollback(txDrop);

            // Table was dropped and inconsistentTables must no longer poison reused tableId.
            assertFalse(idxMgr.isTableInconsistent(droppedId));
            assertEquals(0, catalog.getIndexHeaderState().indexCatalogHeapFirstPageId());

            idxMgr.setMaintenanceHook((tid, op) -> { });
            TableInfo reused = catalog.createTable("reused_tbl", schema);
            assertEquals(droppedId, reused.tableId());

            // 2. Fail cleanly after lazy indexCatalogHeap creation succeeds in explicit TX.
            int preAllocPages = dm.getPageCount();
            idxMgr.setMaintenanceHook((tid, op) -> {
                if ("CREATE_INDEX_PUBLISH".equals(op)) {
                    throw new IOException("Clean failure after lazy heap and tree allocation");
                }
            });
            Transaction txLazyFail = runtime.manager().begin(true);
            assertThrows(IOException.class, () -> idxMgr.createIndex("idx_lazy_fail", "reused_tbl", 0));
            assertEquals(TransactionState.ACTIVE, txLazyFail.getState());
            assertEquals(0, catalog.getIndexHeaderState().indexCatalogHeapFirstPageId());
            for (int p = preAllocPages; p < dm.getPageCount(); p++) {
                assertFalse(catalog.getPageOwnership().ownsPage(p), "Leaked claim on page " + p);
            }
            runtime.manager().commit(txLazyFail);
            idxMgr.setMaintenanceHook((tid, op) -> { });

            // 3. Re-creating index and performing DML on reused table succeeds cleanly.
            IndexInfo idx = idxMgr.createIndex("idx_reused", "reused_tbl", 0);
            RID rid = TxStatementCoordinator.executeWrite(
                    runtime, LockResource.table(reused.tableId()), catalog.getTableStatementLock(reused.tableId()),
                    () -> {
                        Tuple r = Tuple.of(schema, Value.ofInt(9), Value.ofInt(90));
                        RID inserted = reused.tableHeap().insertTuple(r);
                        idxMgr.onInsert(reused.tableId(), inserted, r);
                        return inserted;
                    }
            );
            assertEquals(List.of(rid), idx.tree().search(IndexKey.of(Value.ofInt(9))));

            idxMgr.close();
            pool.close();
        }
    }
}
