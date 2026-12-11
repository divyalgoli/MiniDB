package com.minidb.index;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IndexPersistenceTest {

    @TempDir
    Path tempDir;

    @Test
    void backwardCompatibilityWithPhase34DbAndCreateIndexBackfillAndReopen() throws IOException {
        Path dbFile = tempDir.resolve("compat_index.db");
        Schema schema = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("name", 64, true)
        ));

        // 1. Create a Phase 3/4 database (0 indexes, bytes 20..31 == 0) with existing rows.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo users = catalog.createTable("users", schema);
            for (int i = 1; i <= 50; i++) {
                Value name = (i % 5 == 0) ? Value.ofNull(DataType.VARCHAR) : Value.ofVarchar("user-" + i);
                users.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(i), name));
            }
            bpm.close();
        }

        // 2. Reopen via Catalog + IndexManager -> 0 indexes, then CREATE INDEX backfills all 50 rows.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            IndexManager im = IndexManager.open(catalog);
            assertTrue(im.getUsableIndexesForTable(catalog.getTable("users").orElseThrow().tableId()).isEmpty());

            IndexInfo idx = im.createIndex("idx_users_id", "users", 0);
            IndexInfo nameIdx = im.createIndex("idx_users_name", "users", 1);

            assertEquals(1, idx.tree().search(IndexKey.of(Value.ofInt(25))).size());
            // Null rows (i % 5 == 0 -> 10 rows) omitted from name index -> 40 entries present.
            assertEquals(40, nameIdx.tree().scanAllEntries().size());
            bpm.close();
        }

        // 3. Reopen again -> indexes survive restart and pass logical verification.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            IndexManager im = IndexManager.open(catalog);
            IndexInfo idx = im.getIndex("IDX_USERS_ID").orElseThrow();
            assertEquals(1, idx.tree().search(IndexKey.of(Value.ofInt(42))).size());
        }
    }

    @Test
    void createIndexFailureDuringBackfillLeavesCatalogUsableWhilePage0FailureTriggersFailStop() throws IOException {
        Path dbFile = tempDir.resolve("create_index_fail.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(2, dm, faults);
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo tbl = catalog.createTable("t", schema);
            for (int i = 0; i < 10; i++) {
                tbl.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(i)));
            }
            IndexManager im = IndexManager.open(catalog);

            // Fail during backfill (readPage of table's page 2) AFTER lazy indexCatalogHeap initialized.
            faults.failReadPagePredicate = pageId -> pageId == tbl.firstPageId();
            assertThrows(IOException.class, () -> im.createIndex("idx_abort", "t", 0));

            // Catalog & IndexManager remain healthy and usable; aborted index is not visible.
            faults.reset();
            assertFalse(catalog.isUnusable());
            assertFalse(im.isUnusable());
            assertTrue(im.getIndex("idx_abort").isEmpty());
            assertTrue(im.getUsableIndexesForTable(tbl.tableId()).isEmpty());

            // Now fail Page 0 write when persisting the valid index metadata.
            faults.failWritePagePredicate = pageId -> pageId == Catalog.CATALOG_META_PAGE_ID;
            assertThrows(IOException.class, () -> im.createIndex("idx_p0_fail", "t", 0));

            assertTrue(im.isUnusable());
            assertTrue(catalog.isUnusable());
            assertThrows(IllegalStateException.class, () -> im.createIndex("idx_next", "t", 0));
            assertThrows(IllegalStateException.class, () -> im.getUsableIndexesForTable(tbl.tableId()));

            faults.reset();
        }
    }

    @Test
    void detectsOverlappingIndexPageOwnershipAndLogicalInconsistencyOnReopen() throws IOException {
        Path dbFile = tempDir.resolve("inconsistent_reopen.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));

        // 1. Create table + index, then bypass IndexManager to insert an unindexed row into TableHeap.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo tbl = catalog.createTable("t", schema);
            IndexManager im = IndexManager.open(catalog);
            im.createIndex("idx_id", "t", 0);

            tbl.tableHeap().insertTuple(Tuple.of(schema, Value.ofInt(999)));
            bpm.close();
        }

        // Reopen detects TableHeap row missing from B+Tree.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            assertThrows(IllegalStateException.class, () -> IndexManager.open(catalog));
        }

        // 2. Overlapping physical page ownership: point index rootPageId to table's firstPageId.
        Path overlapDb = tempDir.resolve("overlap_index.db");
        try (DiskManager dm = new DiskManager(overlapDb);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo tbl = catalog.createTable("t", schema);
            IndexManager im = IndexManager.open(catalog);
            IndexInfo idx = im.createIndex("idx_id", "t", 0);

            int indexCatFirst = catalog.getIndexHeaderState().indexCatalogHeapFirstPageId();
            com.minidb.catalog.TableHeap rawIdxCat = com.minidb.catalog.TableHeap.open(
                    bpm, IndexMetadata.INDEX_CATALOG_SCHEMA, indexCatFirst
            );
            RID metaRid = idx.catalogRid();
            IndexMetadata forged = idx.metadata().withRootPageId(tbl.firstPageId());
            rawIdxCat.updateTuple(metaRid, forged.toCatalogTuple());
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(overlapDb);
             BufferPoolManager bpm = new BufferPoolManager(4, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            assertThrows(IllegalStateException.class, () -> IndexManager.open(catalog));
        }
    }

    @Test
    void partialIndexMaintenanceFailureMarksTableIndexesUnusable() throws IOException {
        Path dbFile = tempDir.resolve("partial_maint.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(2, dm, faults);
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo tbl = catalog.createTable("t", schema);
            IndexManager im = IndexManager.open(catalog);
            IndexInfo idx = im.createIndex("idx_id", "t", 0);

            Tuple row = Tuple.of(schema, Value.ofInt(10));
            RID rid = tbl.tableHeap().insertTuple(row);
            im.onInsert(tbl.tableId(), rid, row);

            // Fail B+Tree read/write during second insert maintenance.
            Tuple row2 = Tuple.of(schema, Value.ofInt(20));
            RID rid2 = tbl.tableHeap().insertTuple(row2);
            faults.failReadPagePredicate = pageId -> pageId == idx.rootPageId();
            // Evict root from pool first so fetchPage hits DiskManager.
            bpm.flushAllPages();
            Page dummy = bpm.fetchPage(0);
            bpm.unpinPage(0, false);
            Page dummy2 = bpm.fetchPage(tbl.firstPageId());
            bpm.unpinPage(tbl.firstPageId(), false);

            assertThrows(IOException.class, () -> im.onInsert(tbl.tableId(), rid2, row2));
            assertTrue(im.isTableInconsistent(tbl.tableId()));
            assertFalse(idx.isUsable());
            assertThrows(IllegalStateException.class, () -> im.getUsableIndexesForTable(tbl.tableId()));
            assertThrows(IllegalStateException.class, () -> idx.tree().search(IndexKey.of(Value.ofInt(10))));

            faults.reset();
        }
    }
}
