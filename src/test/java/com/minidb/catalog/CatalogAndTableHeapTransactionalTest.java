package com.minidb.catalog;

import com.minidb.common.RID;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockManager;
import com.minidb.tx.LockResource;
import com.minidb.tx.LogManager;
import com.minidb.tx.RecoveryManager;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxRuntime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatalogAndTableHeapTransactionalTest {

    @TempDir
    Path tempDir;

    private static Schema sampleSchema() {
        return new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("payload", 3000, false)
        ));
    }

    @Test
    void tableHeapRollbackAndSavepointReconcileMultiPageChainAndOwnership() throws Exception {
        Path db = tempDir.resolve("heap_rollback.db");
        Path wal = tempDir.resolve("heap_rollback.wal");
        Schema schema = sampleSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            PageOwnershipRegistry registry = new PageOwnershipRegistry();

            TableHeap heap = TableHeap.create(
                    pool, schema, registry, runtime, LockResource.table(1), DirectTxPolicy.AUTO_COMMIT
            );
            assertEquals(0, heap.getFirstPageId());

            RID committedRid = heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("a".repeat(2500))));
            assertEquals(0, committedRid.pageId());

            // Explicit tx: insert rows causing tail page allocation (page 1), then savepoint + another insert (page 2).
            Transaction tx = runtime.manager().begin(true);
            RID r2 = heap.insertTuple(Tuple.of(schema, Value.ofInt(2), Value.ofVarchar("b".repeat(2500))));
            assertEquals(1, r2.pageId());
            long savepoint = tx.getLastLSN();

            RID r3 = heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("c".repeat(2500))));
            assertEquals(2, r3.pageId());
            assertTrue(registry.ownsPage(2));

            // Savepoint rollback undoes page 2 while keeping page 1.
            runtime.manager().rollbackTo(tx, savepoint);
            assertFalse(registry.ownsPage(2));
            assertTrue(registry.ownsPage(1));
            assertEquals(2, heap.scanAll().size());

            // Full rollback undoes page 1 too, restoring exact single-page chain.
            runtime.manager().rollback(tx);
            assertFalse(registry.ownsPage(1));
            assertTrue(registry.ownsPage(0));
            List<TableRecord> rows = heap.scanAll();
            assertEquals(1, rows.size());
            assertEquals(1, rows.getFirst().tuple().getValue("id").asInt());

            // Auto-commit insert after rollback allocates cleanly and succeeds.
            RID r4 = heap.insertTuple(Tuple.of(schema, Value.ofInt(4), Value.ofVarchar("d".repeat(2500))));
            assertTrue(r4.pageId() >= 1);
            assertEquals(2, heap.scanAll().size());
            pool.close();
        }
    }

    @Test
    void tableHeapRelocatedUpdateRollbackAndRecoveryWorkAcrossReopen() throws Exception {
        Path db = tempDir.resolve("heap_recover.db");
        Path wal = tempDir.resolve("heap_recover.wal");
        Path crashDb = tempDir.resolve("heap_recover_crash.db");
        Path crashWal = tempDir.resolve("heap_recover_crash.wal");
        Schema schema = sampleSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);

            TableInfo users = catalog.createTable("users", schema);
            RID r1 = users.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(10), Value.ofVarchar("x".repeat(1500))));
            RID r2 = users.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(20), Value.ofVarchar("y".repeat(1500))));

            // Relocated update in auto-commit transaction -> durable commit in WAL (pages not explicitly flushed yet).
            RID updated = users.tableHeap().updateTuple(
                    r1,
                    Tuple.of(schema, Value.ofInt(10), Value.ofVarchar("U".repeat(2800)))
            );
            assertTrue(users.tableHeap().deleteTuple(r2));

            // Start an uncommitted explicit transaction making another insert + page allocation.
            Transaction uncommitted = runtime.manager().begin(true);
            users.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(99), Value.ofVarchar("Z".repeat(2800))));

            // Simulate crash before flushing pool or committing `uncommitted`.
            Files.copy(db, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(wal, crashWal, StandardCopyOption.REPLACE_EXISTING);
            assertEquals(TransactionState.ACTIVE, uncommitted.getState());
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (DiskManager dm = new DiskManager(crashDb);
             LogManager lm = LogManager.open(crashWal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertTrue(recovered.committedTransactions() >= 4);
            assertEquals(1, recovered.rolledBackTransactions());

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, recovered.nextTxnId());
            Catalog catalog = Catalog.open(pool, dm, runtime);
            assertEquals(1, catalog.getTableCount());
            TableInfo users = catalog.getTable("users").orElseThrow();
            List<TableRecord> rows = users.tableHeap().scanAll();
            assertEquals(1, rows.size());
            assertEquals(10, rows.getFirst().tuple().getValue("id").asInt());
            assertEquals("U".repeat(2800), rows.getFirst().tuple().getValue("payload").asString());
            pool.close();
        }
    }

    @Test
    void catalogCreateTableRollbackAndCrashRecoveryPreserveMetadataConsistency() throws Exception {
        Path db = tempDir.resolve("catalog_tx.db");
        Path wal = tempDir.resolve("catalog_tx.wal");
        Path crashDb = tempDir.resolve("catalog_tx_crash.db");
        Path crashWal = tempDir.resolve("catalog_tx_crash.wal");
        Schema schema = sampleSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(2, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            Catalog catalog = Catalog.open(pool, dm, runtime);

            TableInfo t1 = catalog.createTable("alpha", schema);
            assertEquals(1, t1.tableId());

            // Pin both frames in pool (size=2) -> createTable fails cleanly before WAL page allocation.
            pool.fetchPage(0);
            pool.fetchPage(1);
            assertThrows(BufferPoolFullException.class, () -> catalog.createTable("failed_tbl", schema));
            assertTrue(pool.unpinPage(0, false));
            assertTrue(pool.unpinPage(1, false));
            assertFalse(catalog.isUnusable());
            assertEquals(1, catalog.getTableCount());
            assertFalse(catalog.hasTable("failed_tbl"));

            // Explicit rollback of createTable + updateIndexHeaderState restores prior counters & PageOwnership.
            Transaction explicit = runtime.manager().begin(true);
            TableInfo t2 = catalog.createTable("beta", schema);
            assertEquals(2, t2.tableId());
            catalog.updateIndexHeaderState(5, 9, 2);
            assertEquals(2, catalog.getTableCount());
            assertTrue(catalog.getPageOwnership().ownsPage(t2.tableHeap().getFirstPageId()));

            runtime.manager().rollback(explicit);
            assertFalse(catalog.isUnusable());
            assertEquals(1, catalog.getTableCount());
            assertFalse(catalog.hasTable("beta"));
            assertFalse(catalog.getPageOwnership().ownsPage(t2.tableHeap().getFirstPageId()));
            assertEquals(new Catalog.IndexHeaderState(0, 0, 0), catalog.getIndexHeaderState());

            // Create a committed table, plus an uncommitted table right before simulated crash.
            TableInfo t3 = catalog.createTable("gamma", schema);
            assertEquals(2, t3.tableId());
            t3.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(7), Value.ofVarchar("persisted")));

            Transaction crashTx = runtime.manager().begin(true);
            catalog.createTable("uncommitted_tbl", schema);
            Files.copy(db, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(wal, crashWal, StandardCopyOption.REPLACE_EXISTING);
            assertEquals(TransactionState.ACTIVE, crashTx.getState());
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (DiskManager dm = new DiskManager(crashDb);
             LogManager lm = LogManager.open(crashWal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            RecoveryResult recovered = RecoveryManager.recover(dm, pool, lm);
            assertEquals(1, recovered.rolledBackTransactions());

            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, recovered.nextTxnId());
            Catalog reopened = Catalog.open(pool, dm, runtime);
            assertEquals(2, reopened.getTableCount());
            assertTrue(reopened.hasTable("alpha"));
            assertTrue(reopened.hasTable("gamma"));
            assertFalse(reopened.hasTable("uncommitted_tbl"));
            assertEquals(7, reopened.getTable("gamma").orElseThrow().tableHeap()
                    .scanAll().getFirst().tuple().getValue("id").asInt());

            // Subsequent table creation gets tableId 3 cleanly.
            TableInfo next = reopened.createTable("delta", schema);
            assertEquals(3, next.tableId());
            pool.close();
        }
    }

    @Test
    void tableHeapTransactionalValidationChecksUnusableBeforeArguments() throws Exception {
        Path db = tempDir.resolve("heap_failstop.db");
        Path wal = tempDir.resolve("heap_failstop.wal");
        Schema schema = sampleSchema();

        try (DiskManager dm = new DiskManager(db);
             LogManager lm = LogManager.open(wal)) {
            BufferPoolManager pool = new BufferPoolManager(4, dm, lm);
            TxRuntime runtime = TxRuntime.create(lm, new LockManager(), pool, 1L);
            TableHeap heap = TableHeap.create(
                    pool, schema, new PageOwnershipRegistry(), runtime, LockResource.table(1), DirectTxPolicy.AUTO_COMMIT
            );
            RID rid = heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("ok")));

            runtime.manager().enterFailStopShutdown();
            assertThrows(IllegalStateException.class, () -> heap.insertTuple(null));
            assertThrows(IllegalStateException.class, () -> heap.deleteTuple(rid));
            pool.closeDiscardingDirtyOnFailStop();
        }
    }
}
