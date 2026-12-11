package com.minidb.catalog;

import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.SlottedPage;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableHeapTest {

    @TempDir
    Path tempDir;

    private static Schema userSchema() {
        return new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("payload", 3500, true)
        ));
    }

    @Test
    void crudAndRelocatingUpdateAcrossMultipleLinkedPagesWithPoolSizeOne() throws IOException {
        Path dbFile = tempDir.resolve("table_crud.db");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            List<RID> inserted = new ArrayList<>();

            // Insert 6 records of ~1500 bytes -> spans multiple linked pages even with poolSize = 1.
            for (int i = 0; i < 6; i++) {
                Tuple t = Tuple.of(schema, Value.ofInt(i), Value.ofVarchar("v" + i + ":" + "x".repeat(1400)));
                inserted.add(heap.insertTuple(t));
            }

            assertTrue(inserted.get(5).pageId() > inserted.get(0).pageId());

            // Verify reads.
            for (int i = 0; i < 6; i++) {
                Tuple read = heap.getTuple(inserted.get(i)).orElseThrow();
                assertEquals(i, read.getValue("id").asInt());
            }

            // In-place smaller update keeps RID.
            Tuple smaller = Tuple.of(schema, Value.ofInt(0), Value.ofVarchar("small"));
            RID sameRid = heap.updateTuple(inserted.get(0), smaller);
            assertEquals(inserted.get(0), sameRid);
            assertEquals("small", heap.getTuple(sameRid).orElseThrow().getValue("payload").asString());

            // Relocating update on page 0 -> grows larger than page 0 remaining space (while page 0 still holds 2 records), moves to new page/slot.
            // First insert another large record or relocate record 2 from page 1 where records 2 & 3 reside.
            // Update record 1 BEFORE shrinking record 0, or verify relocation on record 1 when payload=2800B (> remaining space with r0=5B + r1=2800B? wait: 5+2800<4072, so update r1 before shrinking r0? Actually r0 was already shrunk to 5B, so update r3 on page 1!).
            RID targetRid = inserted.get(3);
            Tuple larger = Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("L:" + "y".repeat(2800)));
            RID relocated = heap.updateTuple(targetRid, larger);
            assertNotEquals(targetRid, relocated);
            assertTrue(heap.getTuple(targetRid).isEmpty());
            assertEquals(larger, heap.getTuple(relocated).orElseThrow());

            // Delete record 2 -> empty afterward, second delete returns false.
            assertTrue(heap.deleteTuple(inserted.get(2)));
            assertFalse(heap.deleteTuple(inserted.get(2)));
            assertTrue(heap.getTuple(inserted.get(2)).isEmpty());

            // Early iterator exit leaves zero leaked pins (verified by bpm.close() succeeding).
            TableIterator it = heap.iterator();
            assertTrue(it.hasNext());
            it.next();

            List<TableRecord> all = heap.scanAll();
            assertEquals(5, all.size());
        }
    }

    @Test
    void rejectsSchemaMismatchAndOversizedTuplesBeforeAllocatingPages() throws IOException {
        Path dbFile = tempDir.resolve("table_validation.db");
        Schema schema = userSchema();
        Schema different = new Schema(List.of(
                Column.notNull("id", DataType.BIGINT),
                Column.varchar("payload", 2000, true)
        ));

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            RID rid = heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("ok")));
            int pagesBefore = dm.getPageCount();

            Tuple wrongSchemaTuple = Tuple.of(different, Value.ofBigInt(1L), Value.ofVarchar("nope"));
            assertThrows(IllegalArgumentException.class, () -> heap.insertTuple(wrongSchemaTuple));
            assertThrows(IllegalArgumentException.class, () -> heap.updateTuple(rid, wrongSchemaTuple));

            Schema bigSchema = new Schema(List.of(Column.varchar("big", 4096, false)));
            TableHeap bigHeap = TableHeap.create(bpm, bigSchema);
            int beforeBigFail = dm.getPageCount();
            Tuple tooBig = Tuple.of(bigSchema, Value.ofVarchar("z".repeat(4070)));
            assertThrows(IllegalArgumentException.class, () -> bigHeap.insertTuple(tooBig));
            assertEquals(beforeBigFail, dm.getPageCount());
            assertEquals(pagesBefore + 1, dm.getPageCount());
        }
    }

    @Test
    void rejectsForeignRidsFromAnotherTable() throws IOException {
        Path dbFile = tempDir.resolve("foreign_rid.db");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            TableHeap tableA = TableHeap.create(bpm, schema);
            TableHeap tableB = TableHeap.create(bpm, schema);

            RID ridB = tableB.insertTuple(Tuple.of(schema, Value.ofInt(99), Value.ofVarchar("b-row")));

            assertThrows(IllegalArgumentException.class, () -> tableA.getTuple(ridB));
            assertThrows(IllegalArgumentException.class, () -> tableA.deleteTuple(ridB));
            assertThrows(IllegalArgumentException.class, () ->
                    tableA.updateTuple(ridB, Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("x"))));
        }
    }

    @Test
    void scanAndIteratorRejectCrossTablePageLinkEvenWhenPrevPageIdMatches() throws IOException {
        Path dbFile = tempDir.resolve("cross_table_link.db");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            TableHeap tableA = TableHeap.create(bpm, schema);
            TableHeap tableB = TableHeap.create(bpm, schema);

            Tuple rowA = Tuple.of(schema, Value.ofInt(10), Value.ofVarchar("table-a-row"));
            Tuple rowB = Tuple.of(schema, Value.ofInt(20), Value.ofVarchar("table-b-row"));
            tableA.insertTuple(rowA);
            RID ridB = tableB.insertTuple(rowB);

            // Corrupt Table A's nextPageId -> Table B's first page, and Table B's prevPageId -> Table A's page.
            Page pageA = bpm.fetchPage(tableA.getFirstPageId());
            pageA.lockWrite();
            try {
                SlottedPage.open(pageA).setNextPageId(tableB.getFirstPageId());
            } finally {
                pageA.unlockWrite();
                bpm.unpinPage(tableA.getFirstPageId(), false);
            }

            Page pageB = bpm.fetchPage(tableB.getFirstPageId());
            pageB.lockWrite();
            try {
                SlottedPage.open(pageB).setPrevPageId(tableA.getFirstPageId());
            } finally {
                pageB.unlockWrite();
                bpm.unpinPage(tableB.getFirstPageId(), false);
            }

            assertThrows(IllegalStateException.class, tableA::scanAll);

            TableIterator it = tableA.iterator();
            assertTrue(it.hasNext());
            assertEquals(rowA, it.next().tuple());
            assertThrows(IllegalStateException.class, it::hasNext);

            assertEquals(rowB, tableB.getTuple(ridB).orElseThrow());
        }
    }

    @Test
    void detectsPageChainCyclesAndLinkCorruption() throws IOException {
        Path dbFile = tempDir.resolve("corrupt_chain.db");
        Schema schema = userSchema();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            // Force a 2-page chain.
            for (int i = 0; i < 3; i++) {
                heap.insertTuple(Tuple.of(schema, Value.ofInt(i), Value.ofVarchar("a".repeat(1500))));
            }

            // Corrupt page 1's nextPageId to point back to page 0 (cycle).
            Page page1 = bpm.fetchPage(1);
            page1.lockWrite();
            try {
                SlottedPage.open(page1).setNextPageId(0);
            } finally {
                page1.unlockWrite();
                bpm.unpinPage(1, false);
            }

            assertThrows(IllegalStateException.class, () -> TableHeap.open(bpm, schema, 0));
            assertThrows(IllegalStateException.class, heap::scanAll);

            // Fix cycle, corrupt prevPageId on page 1 instead.
            Page fix1 = bpm.fetchPage(1);
            fix1.lockWrite();
            try {
                SlottedPage sp = SlottedPage.open(fix1);
                sp.setNextPageId(-1);
                sp.setPrevPageId(99);
            } finally {
                fix1.unlockWrite();
                bpm.unpinPage(1, false);
            }

            assertThrows(IllegalStateException.class, () -> TableHeap.open(bpm, schema, 0));
        }
    }

    @Test
    void failureDuringTailAllocationOrLinkingKeepsExistingChainValid() throws IOException {
        Path dbFile = tempDir.resolve("tail_link_fail.db");
        Schema schema = userSchema();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(1, dm, faults)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("a".repeat(1900))));
            heap.insertTuple(Tuple.of(schema, Value.ofInt(2), Value.ofVarchar("b".repeat(1900))));

            // Next insert overflows page 0 and needs a new page; fail allocatePage.
            faults.failAllocates = true;
            assertThrows(IOException.class, () ->
                    heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("c".repeat(1900)))));

            // Clear allocate failure; now fail writePage when flushing page 1 during link/re-fetch of page 0.
            // With poolSize=1, fetching page 0 to set nextPageId evicts dirty page 1; failing write on page 1 tests link failure!
            faults.failAllocates = false;
            faults.failWritePagePredicate = pageId -> pageId == 1;
            assertThrows(IOException.class, () ->
                    heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("c".repeat(1900)))));

            // Recover faults: existing chain must remain intact and next insert succeeds cleanly.
            faults.reset();
            RID r3 = heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("c".repeat(1900))));
            assertEquals(3, heap.getTuple(r3).orElseThrow().getValue("id").asInt());
            assertEquals(3, heap.scanAll().size());
        }
    }

    @Test
    void relocatedUpdateRollsBackNewTupleWhenOriginalDeleteFails() throws IOException {
        Path dbFile = tempDir.resolve("relocate_rollback.db");
        Schema schema = userSchema();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(1, dm, faults)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            // Page 0 gets r0 (1500B) and r1 (1500B) -> ~3030B used.
            RID r0 = heap.insertTuple(Tuple.of(schema, Value.ofInt(0), Value.ofVarchar("x".repeat(1500))));
            heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("y".repeat(1500))));
            // Page 1 gets r2 (1500B) and r3 (1500B) -> ~3030B used.
            RID r2 = heap.insertTuple(Tuple.of(schema, Value.ofInt(2), Value.ofVarchar("z".repeat(1500))));
            heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("w".repeat(1500))));
            assertEquals(1, r2.pageId());

            // Fail reading page 0 only on its 2nd read (deleteRecordAt(r0) after relocating to page 2).
            faults.failReadPagePredicate = new java.util.function.IntPredicate() {
                int page0Reads = 0;

                @Override
                public boolean test(int pageId) {
                    if (pageId == 0) {
                        page0Reads++;
                        return page0Reads == 2;
                    }
                    return false;
                }
            };

            Tuple largeUpdate = Tuple.of(schema, Value.ofInt(0), Value.ofVarchar("U".repeat(2800)));
            assertThrows(IOException.class, () -> heap.updateTuple(r0, largeUpdate));

            // Rollback succeeded -> TableHeap remains usable, original r0 intact, no duplicate row!
            assertFalse(heap.isUnusable());
            faults.reset();
            List<TableRecord> rows = heap.scanAll();
            assertEquals(4, rows.size());
            assertEquals("x".repeat(1500), heap.getTuple(r0).orElseThrow().getValue("payload").asString());
        }
    }

    @Test
    void relocatedUpdateEntersFailStopWhenBothOriginalDeleteAndRollbackFail() throws IOException {
        Path dbFile = tempDir.resolve("relocate_failstop.db");
        Schema schema = userSchema();
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(1, dm, faults)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            RID r0 = heap.insertTuple(Tuple.of(schema, Value.ofInt(0), Value.ofVarchar("x".repeat(1500))));
            heap.insertTuple(Tuple.of(schema, Value.ofInt(1), Value.ofVarchar("y".repeat(1500))));
            RID r2 = heap.insertTuple(Tuple.of(schema, Value.ofInt(2), Value.ofVarchar("z".repeat(1500))));
            heap.insertTuple(Tuple.of(schema, Value.ofInt(3), Value.ofVarchar("w".repeat(1500))));
            assertEquals(1, r2.pageId());

            Tuple largeUpdate = Tuple.of(schema, Value.ofInt(0), Value.ofVarchar("U".repeat(2800)));

            faults.failReadPagePredicate = new java.util.function.IntPredicate() {
                int page0Reads = 0;

                @Override
                public boolean test(int pageId) {
                    if (pageId == 0) {
                        page0Reads++;
                        return page0Reads == 2; // Fails deleteRecordAt(r0)
                    }
                    return pageId == 2; // Fails rollback delete on newRid (page 2)
                }
            };

            IOException thrown = assertThrows(IOException.class, () -> heap.updateTuple(r0, largeUpdate));
            assertEquals(1, thrown.getSuppressed().length);
            assertTrue(heap.isUnusable());

            assertThrows(IllegalStateException.class, () -> heap.getTuple(r0));
            assertThrows(IllegalStateException.class, heap::scanAll);
            assertThrows(IllegalStateException.class, () -> heap.deleteTuple(r0));
            assertThrows(IllegalStateException.class, () -> heap.insertTuple(largeUpdate));

            // Fail-stop check must also precede null/schema argument validation.
            Schema wrongSchema = new Schema(List.of(Column.notNull("other", DataType.BIGINT)));
            Tuple wrongTuple = Tuple.of(wrongSchema, Value.ofBigInt(1L));
            assertThrows(IllegalStateException.class, () -> heap.insertTuple(null));
            assertThrows(IllegalStateException.class, () -> heap.insertTuple(wrongTuple));
            assertThrows(IllegalStateException.class, () -> heap.getTuple(null));
            assertThrows(IllegalStateException.class, () -> heap.updateTuple(null, largeUpdate));
            assertThrows(IllegalStateException.class, () -> heap.updateTuple(r0, null));
            assertThrows(IllegalStateException.class, () -> heap.updateTuple(r0, wrongTuple));
            assertThrows(IllegalStateException.class, () -> heap.deleteTuple(null));

            faults.reset();
        }
    }

    @Test
    void concurrentInsertsIntoSingleTableProduceConsistentChainWithoutDataLoss() throws Exception {
        Path dbFile = tempDir.resolve("concurrent_table.db");
        Schema schema = new Schema(List.of(
                Column.notNull("worker", DataType.INT),
                Column.varchar("msg", 120, false)
        ));

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm);
             ExecutorService executor = Executors.newFixedThreadPool(4)) {

            TableHeap heap = TableHeap.create(bpm, schema);
            CountDownLatch gate = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();

            for (int w = 0; w < 4; w++) {
                final int workerId = w;
                futures.add(executor.submit(() -> {
                    assertTrue(gate.await(5, TimeUnit.SECONDS));
                    for (int i = 0; i < 25; i++) {
                        heap.insertTuple(Tuple.of(
                                schema,
                                Value.ofInt(workerId),
                                Value.ofVarchar("worker-" + workerId + "-row-" + i + "-" + "p".repeat(60))
                        ));
                    }
                    return null;
                }));
            }

            gate.countDown();
            for (Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }

            List<TableRecord> all = heap.scanAll();
            assertEquals(100, all.size());
        }
    }
}
