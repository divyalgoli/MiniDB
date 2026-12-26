package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableHeap;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.index.IndexManager;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.StorageTestSupport;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.LogManager;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionException;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabaseTransactionIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void commitAndRollbackPersistAcrossCloseAndReopenWithIndexes() throws IOException {
        Path dbFile = tempDir.resolve("tx_commit_rb.db");

        try (Database db = Database.open(dbFile, 8)) {
            db.execute("CREATE TABLE accounts (id INT NOT NULL, balance INT NOT NULL, label VARCHAR(64));");
            db.execute("CREATE INDEX idx_acc_id ON accounts (id);");

            // Insert + COMMIT
            db.execute("BEGIN;");
            db.execute("INSERT INTO accounts VALUES (1, 100, 'Alice');");
            db.execute("COMMIT;");

            // Insert + ROLLBACK
            db.execute("BEGIN;");
            db.execute("INSERT INTO accounts VALUES (2, 200, 'Bob');");
            QueryResult uncommitted = assertInstanceOf(QueryResult.class, db.execute("SELECT id FROM accounts WHERE id = 2;"));
            assertEquals(1, uncommitted.rows().size());
            db.execute("ROLLBACK;");

            // Update + ROLLBACK
            db.execute("BEGIN;");
            db.execute("UPDATE accounts SET balance = 999, label = 'Modified_Long_Label_For_Reloc' WHERE id = 1;");
            db.execute("ROLLBACK;");

            // Delete + ROLLBACK
            db.execute("BEGIN;");
            db.execute("DELETE FROM accounts WHERE id = 1;");
            db.execute("ROLLBACK;");

            QueryResult afterRollbacks = assertInstanceOf(QueryResult.class, db.execute("SELECT id, balance, label FROM accounts WHERE id >= 0;"));
            assertEquals(1, afterRollbacks.rows().size());
            assertEquals(100, afterRollbacks.rows().getFirst().getValue("balance").asInt());
            assertEquals("Alice", afterRollbacks.rows().getFirst().getValue("label").asString());
        }

        try (Database reopened = Database.open(dbFile, 8)) {
            assertNotNull(reopened.getRecoveryResult());
            QueryResult rows = assertInstanceOf(QueryResult.class, reopened.execute("SELECT id, balance, label FROM accounts WHERE id = 1;"));
            assertEquals(1, rows.rows().size());
            assertEquals(100, rows.rows().getFirst().getValue("balance").asInt());
            assertEquals("Alice", rows.rows().getFirst().getValue("label").asString());
            assertEquals(0, assertInstanceOf(QueryResult.class, reopened.execute("SELECT id FROM accounts WHERE id = 2;")).rows().size());
        }
    }

    @Test
    void multiStatementTransactionAndSavepointsRollbackAndReleaseCleanly() throws IOException {
        Path dbFile = tempDir.resolve("savepoints.db");

        try (Database db = Database.open(dbFile, 8)) {
            db.execute("CREATE TABLE items (id INT NOT NULL, qty INT NOT NULL);");
            db.execute("CREATE INDEX idx_items_id ON items (id);");

            db.execute("BEGIN;");
            db.execute("INSERT INTO items VALUES (1, 10);");
            db.execute("SAVEPOINT sp1;");
            db.execute("INSERT INTO items VALUES (2, 20);");
            db.execute("UPDATE items SET qty = 15 WHERE id = 1;");
            db.execute("SAVEPOINT sp2;");
            db.execute("DELETE FROM items WHERE id = 1;");

            // Roll back to sp2 -> row 1 returns with qty=15, row 2 still exists.
            db.execute("ROLLBACK TO SAVEPOINT sp2;");
            QueryResult atSp2 = assertInstanceOf(QueryResult.class, db.execute("SELECT id, qty FROM items WHERE id >= 1;"));
            assertEquals(2, atSp2.rows().size());

            // Roll back to sp1 -> row 2 removed, row 1 restored to qty=10, sp2 invalidated.
            db.execute("ROLLBACK TO SAVEPOINT sp1;");
            assertThrows(TransactionException.class, () -> db.execute("ROLLBACK TO SAVEPOINT sp2;"));
            QueryResult atSp1 = assertInstanceOf(QueryResult.class, db.execute("SELECT qty FROM items WHERE id = 1;"));
            assertEquals(1, atSp1.rows().size());
            assertEquals(10, atSp1.rows().getFirst().getValue("qty").asInt());
            assertEquals(0, assertInstanceOf(QueryResult.class, db.execute("SELECT id FROM items WHERE id = 2;")).rows().size());

            // Create and release sp3 -> sp3 is removed, changes remain, COMMIT persists.
            db.execute("INSERT INTO items VALUES (3, 30);");
            db.execute("SAVEPOINT sp3;");
            db.execute("RELEASE SAVEPOINT sp3;");
            assertThrows(TransactionException.class, () -> db.execute("ROLLBACK TO SAVEPOINT sp3;"));
            db.execute("COMMIT;");
        }

        try (Database reopened = Database.open(dbFile, 8)) {
            QueryResult rows = assertInstanceOf(QueryResult.class, reopened.execute("SELECT id, qty FROM items WHERE id >= 1;"));
            assertEquals(2, rows.rows().size());
        }
    }

    @Test
    void failedStatementInsideExplicitTxRollsBackOnlyFailedStatementAndPreservesPriorWork() throws IOException {
        Path dbFile = tempDir.resolve("stmt_failure_explicit.db");

        try (Database db = Database.open(dbFile, 8)) {
            db.execute("CREATE TABLE orders (id INT NOT NULL, note VARCHAR(3000) NOT NULL);");
            db.execute("CREATE INDEX idx_orders_id ON orders (id);");

            db.execute("BEGIN;");
            db.execute("INSERT INTO orders VALUES (1, 'first');");

            // Runtime execution error during second statement does not abort the explicit TX.
            assertThrows(ExecutionException.class, () -> db.execute("INSERT INTO orders VALUES (2, 'ok'), (1 / 0, 'bad');"));
            assertEquals(TransactionState.ACTIVE, db.getTransactionManager().requireActiveTransaction().getState());
            assertThrows(com.minidb.planner.PlanningException.class, () -> db.execute("CREATE TABLE orders (id INT);"));
            assertThrows(ExecutionException.class, () -> db.execute("UPDATE orders SET id = id / 0 WHERE id = 1;"));
            assertEquals(TransactionState.ACTIVE, db.getTransactionManager().requireActiveTransaction().getState());

            // Explicit TX still commits earlier and later valid statements.
            db.execute("INSERT INTO orders VALUES (2, 'second');");
            db.execute("COMMIT;");
        }

        // Recoverable CREATE INDEX publish-hook failure inside explicit TX rolls back ONLY CREATE INDEX and keeps TX ACTIVE.
        Path hookDb = tempDir.resolve("stmt_hook_recoverable.db");
        try (Database db = Database.open(hookDb, 8)) {
            db.execute("BEGIN;");
            db.execute("CREATE TABLE big (id INT NOT NULL, val INT NOT NULL);");
            db.execute("INSERT INTO big VALUES (1, 100);");

            db.getIndexManager().setMaintenanceHook((tid, op) -> {
                if ("CREATE_INDEX_PUBLISH".equals(op)) {
                    throw new IOException("Clean failure before CREATE INDEX publish");
                }
            });
            assertThrows(IOException.class, () -> db.execute("CREATE INDEX idx_big_id ON big (id);"));
            assertEquals(TransactionState.ACTIVE, db.getTransactionManager().requireActiveTransaction().getState());
            assertTrue(db.getIndexManager().getIndex("idx_big_id").isEmpty());

            db.getIndexManager().setMaintenanceHook((tid, op) -> { });
            db.execute("INSERT INTO big VALUES (2, 200);");
            db.execute("COMMIT;");

            QueryResult rows = assertInstanceOf(QueryResult.class, db.execute("SELECT id FROM big;"));
            assertEquals(List.of(1, 2), rows.rows().stream().map(t -> t.getValue(0).asInt()).sorted().toList());
        }

        try (Database reopened = Database.open(dbFile, 8)) {
            QueryResult res = assertInstanceOf(QueryResult.class, reopened.execute("SELECT id, note FROM orders WHERE id >= 1;"));
            assertEquals(2, res.rows().size());
        }
    }

    @Test
    void rejectsInvalidTxStateTransitionsAndNonTransactionalCommands() throws IOException {
        Path walDb = tempDir.resolve("invalid_states.db");
        try (Database db = Database.open(walDb, 8)) {
            assertThrows(TransactionException.class, () -> db.execute("COMMIT;"));
            assertThrows(TransactionException.class, () -> db.execute("ROLLBACK;"));
            assertThrows(TransactionException.class, () -> db.execute("SAVEPOINT s1;"));
            assertThrows(TransactionException.class, () -> db.execute("ROLLBACK TO SAVEPOINT s1;"));
            assertThrows(TransactionException.class, () -> db.execute("RELEASE SAVEPOINT s1;"));

            db.execute("BEGIN;");
            assertThrows(TransactionException.class, () -> db.execute("BEGIN;"));
            db.execute("ROLLBACK;");
        }

        // Legacy non-WAL Database rejects SQL BEGIN cleanly.
        Path legacyDb = tempDir.resolve("legacy_no_wal.db");
        try (DiskManager dm = new DiskManager(legacyDb);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog cat = Catalog.open(bpm, dm);
            Database db = new Database(dm, bpm, cat);
            assertThrows(IllegalStateException.class, () -> db.execute("BEGIN;"));
            db.close();
        }
    }

    @Test
    void sqlCrashRecoveryPreservesCommittedTransactionsAndRollsBackUncommittedWork() throws Exception {
        Path dbFile = tempDir.resolve("crash.db");
        Path walFile = LogManager.walPathForDatabase(dbFile);
        Path crashDb = tempDir.resolve("crash_copy.db");
        Path crashWal = LogManager.walPathForDatabase(crashDb);

        try (DiskManager dm = new DiskManager(dbFile);
             LogManager lm = LogManager.open(walFile)) {
            BufferPoolManager pool = new BufferPoolManager(8, dm, lm);
            var recovery = com.minidb.tx.RecoveryManager.recover(dm, pool, lm);
            var runtime = com.minidb.tx.TxRuntime.create(lm, new com.minidb.tx.LockManager(), pool, recovery.nextTxnId());
            Catalog catalog = Catalog.open(pool, dm, runtime);
            IndexManager idxMgr = IndexManager.open(catalog);
            Database db = new Database(dm, lm, pool, runtime, catalog, idxMgr, recovery);

            // Committed transaction
            db.executeScript("""
                    CREATE TABLE ledger (id INT NOT NULL, amount INT NOT NULL);
                    CREATE INDEX idx_ledger_id ON ledger (id);
                    INSERT INTO ledger VALUES (1, 100), (2, 200);
                    """);

            // Uncommitted explicit transaction creating another index and modifying existing indexed rows
            db.execute("BEGIN;");
            db.execute("CREATE INDEX idx_ledger_amount ON ledger (amount);");
            db.execute("INSERT INTO ledger VALUES (3, 300);");
            db.execute("UPDATE ledger SET amount = 999 WHERE id = 1;");
            db.execute("DELETE FROM ledger WHERE id = 2;");

            // Simulate sudden crash before commit (WAL has committed + uncommitted records; pool not cleanly closed).
            Files.copy(dbFile, crashDb, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(walFile, crashWal, StandardCopyOption.REPLACE_EXISTING);
            runtime.manager().enterFailStopShutdown();
            idxMgr.close();
            pool.closeDiscardingDirtyOnFailStop();
        }

        try (Database recovered = Database.open(crashDb, 8)) {
            assertNotNull(recovered.getRecoveryResult());
            assertTrue(recovered.getRecoveryResult().committedTransactions() >= 4);
            assertEquals(1, recovered.getRecoveryResult().rolledBackTransactions());

            assertTrue(recovered.getIndexManager().getIndex("idx_ledger_id").isPresent());
            assertTrue(recovered.getIndexManager().getIndex("idx_ledger_amount").isEmpty());

            QueryResult all = assertInstanceOf(QueryResult.class, recovered.execute("SELECT id, amount FROM ledger WHERE id >= 1;"));
            assertEquals(2, all.rows().size());
            QueryResult r1 = assertInstanceOf(QueryResult.class, recovered.execute("SELECT amount FROM ledger WHERE id = 1;"));
            assertEquals(100, r1.rows().getFirst().getValue("amount").asInt());
            QueryResult r2 = assertInstanceOf(QueryResult.class, recovered.execute("SELECT amount FROM ledger WHERE id = 2;"));
            assertEquals(200, r2.rows().getFirst().getValue("amount").asInt());
        }
    }

    @Test
    void selectHoldsSharedLockInExplicitTxAndConcurrentReadersAndWritersCoordinateSafely() throws Exception {
        Path dbFile = tempDir.resolve("read_lock_lifecycle.db");

        try (Database db = Database.open(dbFile, 8);
             ExecutorService pool = Executors.newFixedThreadPool(2)) {
            db.execute("CREATE TABLE t (id INT NOT NULL, val INT NOT NULL);");
            db.execute("CREATE INDEX idx_t_id ON t (id);");
            db.execute("INSERT INTO t VALUES (1, 10);");
            int tableId = db.getTable("t").orElseThrow().tableId();
            LockResource res = LockResource.table(tableId);
            TransactionManager txMgr = db.getTransactionManager();

            // 1. SELECT inside explicit TX retains [S] lock until COMMIT/ROLLBACK, allowing concurrent readers but blocking writers.
            db.execute("BEGIN;");
            Transaction tx = txMgr.requireActiveTransaction();
            QueryResult r = assertInstanceOf(QueryResult.class, db.execute("SELECT val FROM t WHERE id = 1;"));
            assertEquals(10, r.rows().getFirst().getValue(0).asInt());
            assertEquals(LockMode.SHARED, txMgr.getLockManager().getHeldMode(tx.getId(), res).orElse(null));

            Future<Integer> concurrentReader = pool.submit(() -> {
                QueryResult res2 = assertInstanceOf(QueryResult.class, db.execute("SELECT val FROM t WHERE id = 1;"));
                return res2.rows().getFirst().getValue(0).asInt();
            });
            assertEquals(10, concurrentReader.get(5, TimeUnit.SECONDS));

            CountDownLatch writerStarted = new CountDownLatch(1);
            Future<ExecutionResult> blockedWriter = pool.submit(() -> {
                writerStarted.countDown();
                return db.execute("INSERT INTO t VALUES (2, 20);");
            });
            assertTrue(writerStarted.await(5, TimeUnit.SECONDS));
            while (!txMgr.getLockManager().hasQueuedWaiters(res)) {
                Thread.onSpinWait();
            }
            assertFalse(blockedWriter.isDone());

            db.execute("COMMIT;");
            assertEquals(1, assertInstanceOf(UpdateResult.class, blockedWriter.get(5, TimeUnit.SECONDS)).affectedRows());

            // 2. TableHeap.scanAll and iterator enforce active TX isolation on WAL-backed tables.
            TableHeap heap = db.getTable("t").orElseThrow().tableHeap();
            assertEquals(2, heap.scanAll().size());
            assertThrows(TransactionException.class, heap::iterator);
            db.execute("BEGIN;");
            assertTrue(heap.iterator().hasNext());
            db.execute("ROLLBACK;");
        }
    }

    @Test
    void databaseCloseRejectsActiveTxRetriesOnFlushFaultAndEnforcesFailStopOnUnrecoverableErrors()
            throws Exception {
        Path dbFile = tempDir.resolve("lifecycle_faults.db");
        Path walFile = LogManager.walPathForDatabase(dbFile);
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        // 1. Refuse close while explicit TX is active; allow retry after transient buffer pool flush fault.
        DiskManager dm = new DiskManager(dbFile);
        LogManager lm = LogManager.open(walFile);
        BufferPoolManager bpm = StorageTestSupport.newFaultyStrictBufferPool(8, dm, lm, faults);
        var recovery = com.minidb.tx.RecoveryManager.recover(dm, bpm, lm);
        var runtime = com.minidb.tx.TxRuntime.create(lm, new com.minidb.tx.LockManager(), bpm, recovery.nextTxnId());
        Catalog catalog = Catalog.open(bpm, dm, runtime);
        IndexManager idxMgr = IndexManager.open(catalog);
        Database db = new Database(dm, lm, bpm, runtime, catalog, idxMgr, recovery);

        db.execute("CREATE TABLE items (id INT NOT NULL);");
        db.execute("CREATE INDEX idx_items_id ON items (id);");

        db.execute("BEGIN;");
        db.execute("INSERT INTO items VALUES (1);");
        assertThrows(IllegalStateException.class, db::close);
        assertFalse(db.isClosed());
        db.execute("COMMIT;");

        faults.failFlushes = true;
        assertThrows(IOException.class, db::close);
        assertFalse(db.isClosed());
        assertFalse(idxMgr.isClosed());
        assertFalse(lm.isClosed());
        assertFalse(dm.isClosed());

        faults.reset();
        db.close();
        assertTrue(db.isClosed());
        assertTrue(idxMgr.isClosed());
        assertTrue(lm.isClosed());
        assertTrue(dm.isClosed());

        // 2. Partial startup failure closes LogManager & DiskManager so locked files can be removed cleanly.
        Path corruptWalDb = tempDir.resolve("corrupt_startup.db");
        Files.write(LogManager.walPathForDatabase(corruptWalDb), new byte[] {1, 2, 3, 4});
        assertThrows(IOException.class, () -> Database.open(corruptWalDb));
        assertTrue(Files.deleteIfExists(corruptWalDb));
        assertTrue(Files.deleteIfExists(LogManager.walPathForDatabase(corruptWalDb)));

        // 3. Fail-stop / IN_DOUBT state refuses recovery & SQL commands and tears down cleanly via close().
        try (Database dbFail = Database.open(dbFile, 8)) {
            Catalog catRef = dbFail.getCatalog();
            IndexManager idxRef = dbFail.getIndexManager();
            dbFail.execute("BEGIN;");
            dbFail.execute("INSERT INTO items VALUES (2);");
            dbFail.getTransactionManager().enterFailStopShutdown();
            assertThrows(IllegalStateException.class, () -> dbFail.execute("SELECT * FROM items;"));
            assertThrows(IllegalStateException.class, () -> dbFail.execute("COMMIT;"));
            assertThrows(IllegalStateException.class, () -> dbFail.execute("ROLLBACK;"));
            dbFail.close();
            assertTrue(dbFail.isClosed());
            assertTrue(catRef.isUnusable());
            assertTrue(idxRef.isClosed());
        }

        // Reopen cleanly verifies committed row 1 survived while uncommitted fail-stop row 2 was undone.
        try (Database reopened = Database.open(dbFile, 8)) {
            QueryResult q = assertInstanceOf(QueryResult.class, reopened.execute("SELECT id FROM items WHERE id >= 1;"));
            assertEquals(1, q.rows().size());
            assertEquals(1, q.rows().getFirst().getValue(0).asInt());
        }
    }
}
