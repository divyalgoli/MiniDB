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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatalogPersistenceTest {

    @TempDir
    Path tempDir;

    @Test
    void emptyCatalogAndMultiTableDataSurviveCloseAndReopenWithPoolSizeOne() throws IOException {
        Path dbFile = tempDir.resolve("catalog_persist.db");

        Schema usersSchema = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("username", 64, false),
                Column.of("balance", DataType.DOUBLE)
        ));
        Schema eventsSchema = new Schema(List.of(
                Column.notNull("event_id", DataType.BIGINT),
                Column.notNull("ok", DataType.BOOLEAN),
                Column.varchar("note", 100, true)
        ));

        RID aliceRid;
        RID bobRid;
        RID eventRid;

        // First open empty DB -> 0 tables; reopen empty DB cleanly.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            assertEquals(0, catalog.getTableCount());
        }

        // Reopen, create 2 tables, insert/update/delete rows.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            assertEquals(0, catalog.getTableCount());

            TableInfo users = catalog.createTable("Users", usersSchema);
            TableInfo events = catalog.createTable("Events", eventsSchema);

            assertEquals(1, users.tableId());
            assertEquals(2, events.tableId());
            assertEquals(2, catalog.getTableCount());

            aliceRid = users.tableHeap().insertTuple(
                    Tuple.of(usersSchema, Value.ofInt(1), Value.ofVarchar("alice"), Value.ofDouble(120.5))
            );
            bobRid = users.tableHeap().insertTuple(
                    Tuple.of(usersSchema, Value.ofInt(2), Value.ofVarchar("bob"), Value.ofNull(DataType.DOUBLE))
            );
            RID tempRid = users.tableHeap().insertTuple(
                    Tuple.of(usersSchema, Value.ofInt(3), Value.ofVarchar("temp"), Value.ofDouble(0.0))
            );
            assertTrue(users.tableHeap().deleteTuple(tempRid));
            bobRid = users.tableHeap().updateTuple(
                    bobRid,
                    Tuple.of(usersSchema, Value.ofInt(2), Value.ofVarchar("bob_updated"), Value.ofDouble(99.0))
            );

            eventRid = events.tableHeap().insertTuple(
                    Tuple.of(eventsSchema, Value.ofBigInt(9001L), Value.ofBoolean(true), Value.ofNull(DataType.VARCHAR))
            );
        }

        // Reopen and verify all schemas, table IDs, case-insensitive lookup, and tuples match.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {
            Catalog reopened = Catalog.open(bpm, dm);
            assertEquals(2, reopened.getTableCount());
            assertTrue(reopened.hasTable("USERS"));
            assertTrue(reopened.hasTable("events"));

            TableInfo users = reopened.getTable("users").orElseThrow();
            TableInfo events = reopened.getTable(2).orElseThrow();
            assertEquals(usersSchema, users.schema());
            assertEquals(eventsSchema, events.schema());

            List<TableRecord> userRows = users.tableHeap().scanAll();
            assertEquals(2, userRows.size());
            assertEquals("alice", users.tableHeap().getTuple(aliceRid).orElseThrow().getValue("username").asString());
            assertEquals("bob_updated", users.tableHeap().getTuple(bobRid).orElseThrow().getValue("username").asString());
            assertTrue(events.tableHeap().getTuple(eventRid).orElseThrow().getValue("note").isNull());

            // Creating another table after reopen assigns tableId 3 cleanly.
            TableInfo third = reopened.createTable("metrics", usersSchema);
            assertEquals(3, third.tableId());
        }
    }

    @Test
    void createTableFailureOnPage0FlushMarksCatalogUnusableAndFailsReopenValidation() throws IOException {
        Path dbFile = tempDir.resolve("catalog_partial_fail.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();

        try (DiskManager dm = new DiskManager(dbFile)) {
            BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(2, dm, faults);
            Catalog catalog = Catalog.open(bpm, dm);

            // Healthy Catalog handles null/blank argument checks normally.
            assertFalse(catalog.hasTable(null));
            assertFalse(catalog.hasTable("   "));
            assertThrows(IllegalArgumentException.class, () -> catalog.getTable((String) null));
            assertThrows(IllegalArgumentException.class, () -> catalog.getTable(""));

            // Let catalogHeap & user table pages flush, but fail Page 0 flush in createTable Step 5.
            faults.failWritePagePredicate = pageId -> pageId == Catalog.CATALOG_META_PAGE_ID;

            assertThrows(IOException.class, () -> catalog.createTable("broken_tbl", schema));
            assertTrue(catalog.isUnusable());

            // Every subsequent Catalog operation (including null/blank args) must be rejected with IllegalStateException.
            assertThrows(IllegalStateException.class, () -> catalog.createTable("other", schema));
            assertThrows(IllegalStateException.class, () -> catalog.createTable(null, schema));
            assertThrows(IllegalStateException.class, () -> catalog.getTable("broken_tbl"));
            assertThrows(IllegalStateException.class, () -> catalog.getTable((String) null));
            assertThrows(IllegalStateException.class, () -> catalog.getTable(""));
            assertThrows(IllegalStateException.class, () -> catalog.getTable(1));
            assertThrows(IllegalStateException.class, () -> catalog.hasTable("broken_tbl"));
            assertThrows(IllegalStateException.class, () -> catalog.hasTable(null));
            assertThrows(IllegalStateException.class, () -> catalog.hasTable(""));
            assertThrows(IllegalStateException.class, catalog::listTables);
            assertThrows(IllegalStateException.class, catalog::getTableCount);

            // Simulate process restart from the persisted .db state (Page 0 write did not reach disk).
            try (DiskManager reopenDm = new DiskManager(dbFile);
                 BufferPoolManager reopenBpm = new BufferPoolManager(2, reopenDm)) {
                assertThrows(IllegalStateException.class, () -> Catalog.open(reopenBpm, reopenDm));
            }
        }
    }

    @Test
    void rejectsTwoTablesSharingFirstPageIdAndOverlappingPageChains() throws IOException {
        Path sharedFirstDb = tempDir.resolve("shared_first.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));

        // Build valid 2-table DB, then overwrite table 2's catalog record to claim table 1's firstPageId.
        try (DiskManager dm = new DiskManager(sharedFirstDb);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo t1 = catalog.createTable("t1", schema);
            catalog.createTable("t2", schema);

            TableHeap rawCatHeap = TableHeap.open(bpm, Catalog.CATALOG_SCHEMA, 1);
            List<TableRecord> records = rawCatHeap.scanAll();
            TableMetadata t2Meta = TableMetadata.fromCatalogTuple(records.get(1).tuple());
            TableMetadata forged = new TableMetadata(t2Meta.tableId(), t2Meta.tableName(), t2Meta.schema(), t1.firstPageId());
            rawCatHeap.updateTuple(records.get(1).rid(), forged.toCatalogTuple(Catalog.CATALOG_SCHEMA));
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(sharedFirstDb);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            assertThrows(IllegalStateException.class, () -> Catalog.open(bpm, dm));
        }

        // Overlapping page chains: link t2's first page -> t1's second data page.
        Path overlapChainDb = tempDir.resolve("overlap_chain.db");
        Schema bigSchema = new Schema(List.of(
                Column.notNull("id", DataType.INT),
                Column.varchar("txt", 2500, false)
        ));
        int t1SecondPageId;
        int t2FirstPageId;

        try (DiskManager dm = new DiskManager(overlapChainDb);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            TableInfo t1 = catalog.createTable("t1", bigSchema);
            TableInfo t2 = catalog.createTable("t2", bigSchema);

            t1.tableHeap().insertTuple(Tuple.of(bigSchema, Value.ofInt(1), Value.ofVarchar("a".repeat(2200))));
            RID secondRow = t1.tableHeap().insertTuple(
                    Tuple.of(bigSchema, Value.ofInt(2), Value.ofVarchar("b".repeat(2200)))
            );
            t1SecondPageId = secondRow.pageId();
            t2FirstPageId = t2.firstPageId();

            Page t2Page = bpm.fetchPage(t2FirstPageId);
            t2Page.lockWrite();
            try {
                SlottedPage.open(t2Page).setNextPageId(t1SecondPageId);
            } finally {
                t2Page.unlockWrite();
                bpm.unpinPage(t2FirstPageId, false);
            }
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(overlapChainDb);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            assertThrows(IllegalStateException.class, () -> Catalog.open(bpm, dm));
        }
    }

    @Test
    void detectsCorruptPage0HeadersMissingRecordsAndOverflowGuards() throws IOException {
        Path dbFile = tempDir.resolve("catalog_checks.db");
        Schema schema = new Schema(List.of(Column.notNull("id", DataType.INT)));

        // Reject duplicate case-insensitive names and oversized names/schemas BEFORE allocating pages.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            catalog.createTable("Users", schema);
            int pagesBefore = dm.getPageCount();

            assertThrows(IllegalArgumentException.class, () -> catalog.createTable("users", schema));
            assertThrows(IllegalArgumentException.class, () -> catalog.createTable("x".repeat(129), schema));

            List<Column> manyCols = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                manyCols.add(Column.varchar("very_long_column_name_" + i, 32, true));
            }
            Schema hugeSchema = new Schema(manyCols);
            assertThrows(IllegalArgumentException.class, () -> catalog.createTable("huge", hugeSchema));
            assertEquals(pagesBefore, dm.getPageCount());

            // Corrupt Page 0 tableCount to 5 (missing catalog records).
            Page p0 = bpm.fetchPage(0);
            p0.lockWrite();
            try {
                p0.asByteBuffer().putInt(16, 5);
                p0.markDirty();
            } finally {
                p0.unlockWrite();
                bpm.unpinPage(0, false);
            }
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            assertThrows(IllegalStateException.class, () -> Catalog.open(bpm, dm));
        }

        // Corrupt Page 0 magic -> rejected.
        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            Page p0 = bpm.fetchPage(0);
            p0.lockWrite();
            try {
                ByteBuffer buf = p0.asByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                buf.putInt(16, 1); // restore tableCount
                buf.putInt(8, Integer.MAX_VALUE); // test nextTableId overflow protection first
                p0.markDirty();
            } finally {
                p0.unlockWrite();
                bpm.unpinPage(0, false);
            }
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            Catalog maxIdCatalog = Catalog.open(bpm, dm);
            assertThrows(IllegalStateException.class, () -> maxIdCatalog.createTable("overflow_tbl", schema));

            Page p0 = bpm.fetchPage(0);
            p0.lockWrite();
            try {
                p0.asByteBuffer().putInt(0, 0x12345678); // bad magic
                p0.markDirty();
            } finally {
                p0.unlockWrite();
                bpm.unpinPage(0, false);
            }
            bpm.close();
        }

        try (DiskManager dm = new DiskManager(dbFile);
             BufferPoolManager bpm = new BufferPoolManager(2, dm)) {
            assertThrows(IllegalStateException.class, () -> Catalog.open(bpm, dm));
        }

        // Non-empty raw DB without catalog header -> rejected.
        Path rawDb = tempDir.resolve("raw_uninit.db");
        try (DiskManager dm = new DiskManager(rawDb);
             BufferPoolManager bpm = new BufferPoolManager(1, dm)) {
            dm.allocatePage();
            assertThrows(IllegalStateException.class, () -> Catalog.open(bpm, dm));
            assertFalse(bpm.isClosed());
        }
    }
}
