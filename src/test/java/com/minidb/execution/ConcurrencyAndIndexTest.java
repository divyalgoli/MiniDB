package com.minidb.execution;

import com.minidb.index.IndexInfo;
import com.minidb.index.IndexManager;
import com.minidb.planner.LogicalPlan;
import com.minidb.planner.Optimizer;
import com.minidb.planner.PhysicalPlan;
import com.minidb.planner.Planner;
import com.minidb.sql.Parser;
import com.minidb.tx.LockResource;
import com.minidb.tx.TransactionManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConcurrencyAndIndexTest {

    @TempDir
    Path tempDir;

    @Test
    void readerCannotObserveGapBetweenTableInsertAndIndexInsert() throws Exception {
        Path dbPath = tempDir.resolve("concurrent_reader_gap.db");
        try (Database db = Database.open(dbPath);
             ExecutorService pool = Executors.newFixedThreadPool(2)) {
            db.execute("CREATE TABLE items (id INT NOT NULL, val INT);");
            db.execute("CREATE INDEX idx_id ON items (id);");

            IndexManager idxMgr = db.getIndexManager();
            int tableId = db.getTable("items").orElseThrow().tableId();

            CountDownLatch writerInGap = new CountDownLatch(1);
            CountDownLatch allowWriterResume = new CountDownLatch(1);
            AtomicBoolean hookArmed = new AtomicBoolean(true);

            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == tableId && "INSERT".equals(op) && hookArmed.compareAndSet(true, false)) {
                    writerInGap.countDown();
                    awaitLatch(allowWriterResume);
                }
            });

            Future<ExecutionResult> writerFuture = pool.submit(() ->
                    db.execute("INSERT INTO items VALUES (42, 99);")
            );
            assertTrue(writerInGap.await(5, TimeUnit.SECONDS));

            // Reader tries an IndexScan while writer holds table writeLock between TableHeap and B+Tree writes.
            CountDownLatch readerStarted = new CountDownLatch(1);
            Future<QueryResult> readerFuture = pool.submit(() -> {
                readerStarted.countDown();
                return (QueryResult) db.execute("SELECT val FROM items WHERE id = 42;");
            });

            assertTrue(readerStarted.await(5, TimeUnit.SECONDS));
            waitForTableContention(db, tableId);
            // Proves deterministically that reader blocks cleanly on table lock while writer is paused.
            assertFalse(readerFuture.isDone());

            allowWriterResume.countDown();
            assertEquals(1, ((UpdateResult) writerFuture.get(5, TimeUnit.SECONDS)).affectedRows());

            QueryResult result = readerFuture.get(5, TimeUnit.SECONDS);
            assertEquals(1, result.rows().size());
            assertEquals(99, result.rows().getFirst().getValue(0).asInt());
        }
    }

    @Test
    void secondWriterCannotInterleaveDuringTableAndIndexMutation() throws Exception {
        Path dbPath = tempDir.resolve("concurrent_two_writers.db");
        try (Database db = Database.open(dbPath);
             ExecutorService pool = Executors.newFixedThreadPool(2)) {
            db.execute("CREATE TABLE items (id INT NOT NULL, v INT);");
            db.execute("CREATE INDEX idx_id ON items (id);");
            db.execute("INSERT INTO items VALUES (1, 10);");

            IndexManager idxMgr = db.getIndexManager();
            int tableId = db.getTable("items").orElseThrow().tableId();

            CountDownLatch writer1Paused = new CountDownLatch(1);
            CountDownLatch releaseWriter1 = new CountDownLatch(1);
            AtomicBoolean pauseFirst = new AtomicBoolean(true);

            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == tableId && "UPDATE".equals(op) && pauseFirst.compareAndSet(true, false)) {
                    writer1Paused.countDown();
                    awaitLatch(releaseWriter1);
                }
            });

            Future<ExecutionResult> writer1 = pool.submit(() ->
                    db.execute("UPDATE items SET id = 2, v = 20 WHERE id = 1;")
            );
            assertTrue(writer1Paused.await(5, TimeUnit.SECONDS));

            Future<ExecutionResult> writer2 = pool.submit(() ->
                    db.execute("INSERT INTO items VALUES (2, 30);")
            );
            waitForTableContention(db, tableId);
            assertFalse(writer2.isDone());

            releaseWriter1.countDown();
            assertEquals(1, ((UpdateResult) writer1.get(5, TimeUnit.SECONDS)).affectedRows());
            assertEquals(1, ((UpdateResult) writer2.get(5, TimeUnit.SECONDS)).affectedRows());

            QueryResult qr = (QueryResult) db.execute("SELECT v FROM items WHERE id = 2;");
            assertEquals(2, qr.rows().size());
            List<Integer> vals = qr.rows().stream().map(t -> t.getValue(0).asInt()).sorted().toList();
            assertEquals(List.of(20, 30), vals);
        }
    }

    @Test
    void independentTablesOperateConcurrentlyWithoutBlocking() throws Exception {
        Path dbPath = tempDir.resolve("concurrent_two_tables.db");
        try (Database db = Database.open(dbPath);
             ExecutorService pool = Executors.newFixedThreadPool(2)) {
            db.execute("CREATE TABLE t1 (id INT NOT NULL);");
            db.execute("CREATE TABLE t2 (id INT NOT NULL);");
            db.execute("CREATE INDEX idx_t1 ON t1 (id);");
            db.execute("CREATE INDEX idx_t2 ON t2 (id);");

            IndexManager idxMgr = db.getIndexManager();
            int t1Id = db.getTable("t1").orElseThrow().tableId();

            CountDownLatch t1Paused = new CountDownLatch(1);
            CountDownLatch releaseT1 = new CountDownLatch(1);
            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == t1Id && "INSERT".equals(op)) {
                    t1Paused.countDown();
                    awaitLatch(releaseT1);
                }
            });

            Future<ExecutionResult> t1Writer = pool.submit(() -> db.execute("INSERT INTO t1 VALUES (100);"));
            assertTrue(t1Paused.await(5, TimeUnit.SECONDS));

            // t2 operations complete completely while t1 writer is still paused holding t1 writeLock.
            Callable<Integer> t2Work = () -> {
                db.execute("INSERT INTO t2 VALUES (200);");
                QueryResult res = (QueryResult) db.execute("SELECT id FROM t2 WHERE id = 200;");
                return res.rows().getFirst().getValue(0).asInt();
            };
            Future<Integer> t2Future = pool.submit(t2Work);
            assertEquals(200, t2Future.get(5, TimeUnit.SECONDS));

            releaseT1.countDown();
            assertEquals(1, ((UpdateResult) t1Writer.get(5, TimeUnit.SECONDS)).affectedRows());
        }
    }

    @Test
    void allLocksReleasedAfterFailedIndexMaintenance() throws IOException {
        Path dbPath = tempDir.resolve("concurrent_lock_release_on_failure.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE items (id INT NOT NULL, name VARCHAR(20));");
            db.execute("CREATE INDEX idx_id ON items (id);");

            IndexManager idxMgr = db.getIndexManager();
            int tableId = db.getTable("items").orElseThrow().tableId();
            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == tableId && "INSERT".equals(op)) {
                    throw new IOException("Simulated disk fault during index insert");
                }
            });

            assertThrows(IOException.class, () -> db.execute("INSERT INTO items VALUES (1, 'a');"));
            assertFalse(db.getCatalog().getTableStatementLock(tableId).isWriteLocked());

            // Table is now marked inconsistent, so all subsequent reads and writes fail cleanly with IllegalStateException.
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM items;"));
            assertThrows(IllegalStateException.class, () -> db.execute("INSERT INTO items VALUES (2, 'b');"));
            assertThrows(IllegalStateException.class, () -> db.execute("UPDATE items SET name = 'z';"));
            assertThrows(IllegalStateException.class, () -> db.execute("DELETE FROM items WHERE id = 1;"));
        }
    }

    @Test
    void concurrentIndexPublicationNeverExposesPartialStateToOptimizer() throws Exception {
        Path dbPath = tempDir.resolve("concurrent_index_publication.db");
        try (Database db = Database.open(dbPath);
             ExecutorService pool = Executors.newFixedThreadPool(3)) {
            db.execute("CREATE TABLE items (id INT NOT NULL, v INT NOT NULL);");
            db.execute("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30);");
            db.execute("CREATE INDEX idx_id ON items (id);");

            IndexManager idxMgr = db.getIndexManager();
            int tableId = db.getTable("items").orElseThrow().tableId();
            LogicalPlan logicalV = new Planner().planLogical(
                    Parser.parseStatement("SELECT id FROM items WHERE v = 10;"),
                    db.getCatalog(),
                    idxMgr
            );

            CountDownLatch beforePublish = new CountDownLatch(1);
            CountDownLatch allowPublish = new CountDownLatch(1);
            CountDownLatch prePublishVerified = new CountDownLatch(1);

            idxMgr.setMaintenanceHook((tid, op) -> {
                if (tid == tableId && "CREATE_INDEX_PUBLISH".equals(op)) {
                    beforePublish.countDown();
                    awaitLatch(allowPublish);
                }
            });

            Future<ExecutionResult> createFuture = pool.submit(() ->
                    db.execute("CREATE INDEX idx_v ON items (v);")
            );
            assertTrue(beforePublish.await(5, TimeUnit.SECONDS));

            // Phase A (paused before publish): repeated optimizer & catalog snapshots see only idx_id and SeqScan.
            for (int i = 0; i < 25; i++) {
                List<IndexInfo> snapshot = idxMgr.getUsableIndexesForTable(tableId);
                assertEquals(1, snapshot.size());
                assertEquals("idx_id", snapshot.getFirst().name());
                assertTrue(idxMgr.getIndex("idx_v").isEmpty());

                PhysicalPlan.ProjectPlan proj = assertInstanceOf(
                        PhysicalPlan.ProjectPlan.class,
                        Optimizer.optimize(logicalV, idxMgr)
                );
                PhysicalPlan.FilterPlan filter = assertInstanceOf(PhysicalPlan.FilterPlan.class, proj.child());
                assertInstanceOf(PhysicalPlan.SeqScanPlan.class, filter.child());
            }

            // Phase B: overlap concurrent planner/optimizer lookups with the actual publication step.
            Callable<Void> concurrentPlannerWorker = () -> {
                prePublishVerified.countDown();
                for (int i = 0; i < 500; i++) {
                    List<IndexInfo> snapshot = idxMgr.getUsableIndexesForTable(tableId);
                    assertTrue(snapshot.size() == 1 || snapshot.size() == 2);
                    for (IndexInfo info : snapshot) {
                        assertTrue(info.isUsable());
                        assertTrue(info.name().equals("idx_id") || info.name().equals("idx_v"));
                    }
                    PhysicalPlan.ProjectPlan proj = assertInstanceOf(
                            PhysicalPlan.ProjectPlan.class,
                            Optimizer.optimize(logicalV, idxMgr)
                    );
                    if (proj.child() instanceof PhysicalPlan.IndexScanPlan idxScan) {
                        assertEquals("idx_v", idxScan.index().name());
                    } else {
                        PhysicalPlan.FilterPlan filter = assertInstanceOf(PhysicalPlan.FilterPlan.class, proj.child());
                        assertInstanceOf(PhysicalPlan.SeqScanPlan.class, filter.child());
                    }
                }
                return null;
            };

            Future<Void> reader1 = pool.submit(concurrentPlannerWorker);
            Future<Void> reader2 = pool.submit(concurrentPlannerWorker);
            assertTrue(prePublishVerified.await(5, TimeUnit.SECONDS));
            allowPublish.countDown();

            createFuture.get(5, TimeUnit.SECONDS);
            reader1.get(5, TimeUnit.SECONDS);
            reader2.get(5, TimeUnit.SECONDS);

            // Subsequent planning after completion deterministically selects the new index.
            PhysicalPlan.ProjectPlan postProj = assertInstanceOf(
                    PhysicalPlan.ProjectPlan.class,
                    db.plan("SELECT id FROM items WHERE v = 10;")
            );
            PhysicalPlan.IndexScanPlan postIdx = assertInstanceOf(PhysicalPlan.IndexScanPlan.class, postProj.child());
            assertEquals("idx_v", postIdx.index().name());
        }
    }

    private static void waitForTableContention(Database db, int tableId) {
        TransactionManager tm = db.getTransactionManager();
        if (tm != null) {
            LockResource res = LockResource.table(tableId);
            while (!tm.getLockManager().hasQueuedWaiters(res)) {
                Thread.onSpinWait();
            }
        } else {
            while (!db.getCatalog().getTableStatementLock(tableId).hasQueuedThreads()) {
                Thread.onSpinWait();
            }
        }
    }

    private static void awaitLatch(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IOException("Timed out waiting on test coordination latch");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting on test coordination latch", ex);
        }
    }
}
