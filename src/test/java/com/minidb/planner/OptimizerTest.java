package com.minidb.planner;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Value;
import com.minidb.index.IndexKey;
import com.minidb.index.IndexManager;
import com.minidb.sql.Parser;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptimizerTest {

    @TempDir
    Path tempDir;

    private final Planner planner = new Planner();

    @Test
    void selectsIndexScanForEqualityAndRangePredicatesAndCombinesBounds() throws IOException {
        Path dbPath = tempDir.resolve("opt_select.db");
        try (DiskManager dm = new DiskManager(dbPath);
             BufferPoolManager bpm = new BufferPoolManager(8, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            catalog.createTable("users", new Schema(List.of(
                    Column.notNull("id", DataType.INT),
                    Column.notNull("age", DataType.INT),
                    Column.varchar("name", 64, true),
                    Column.of("score", DataType.DOUBLE)
            )));
            IndexManager idxMgr = IndexManager.open(catalog);
            idxMgr.createIndex("idx_id", "users", 0);
            idxMgr.createIndex("idx_age", "users", 1);

            // Equality removes redundant FilterPlan.
            PhysicalPlan eqPlan = planner.plan(
                    Parser.parseStatement("SELECT name FROM users WHERE id = 42;"),
                    catalog,
                    idxMgr
            );
            PhysicalPlan.ProjectPlan eqProj = assertInstanceOf(PhysicalPlan.ProjectPlan.class, eqPlan);
            PhysicalPlan.IndexScanPlan eqScan = assertInstanceOf(PhysicalPlan.IndexScanPlan.class, eqProj.child());
            assertEquals("idx_id", eqScan.index().name());
            assertEquals(IndexKey.of(Value.ofInt(42)), eqScan.range().lowKey());
            assertEquals(IndexKey.of(Value.ofInt(42)), eqScan.range().highKey());
            assertTrue(eqScan.range().lowInclusive());
            assertTrue(eqScan.range().highInclusive());

            // Combined AND bounds on same column + reversed literal comparison + residual predicate.
            PhysicalPlan rangePlan = planner.plan(
                    Parser.parseStatement("SELECT * FROM users WHERE 20 <= age AND age < 30 AND name IS NOT NULL;"),
                    catalog,
                    idxMgr
            );
            PhysicalPlan.FilterPlan residualFilter = assertInstanceOf(PhysicalPlan.FilterPlan.class, rangePlan);
            PhysicalPlan.IndexScanPlan ageScan = assertInstanceOf(PhysicalPlan.IndexScanPlan.class, residualFilter.child());
            assertEquals("idx_age", ageScan.index().name());
            assertEquals(IndexKey.of(Value.ofInt(20)), ageScan.range().lowKey());
            assertTrue(ageScan.range().lowInclusive());
            assertEquals(IndexKey.of(Value.ofInt(30)), ageScan.range().highKey());
            assertFalse(ageScan.range().highInclusive());

            // Equality index beats one-sided range index on another column.
            PhysicalPlan multiPlan = planner.plan(
                    Parser.parseStatement("SELECT * FROM users WHERE age >= 18 AND id = 7;"),
                    catalog,
                    idxMgr
            );
            PhysicalPlan.FilterPlan multiFilter = assertInstanceOf(PhysicalPlan.FilterPlan.class, multiPlan);
            PhysicalPlan.IndexScanPlan chosen = assertInstanceOf(PhysicalPlan.IndexScanPlan.class, multiFilter.child());
            assertEquals("idx_id", chosen.index().name());
        }
    }

    @Test
    void retainsSeqScanForUnsupportedPredicatesAndValidatesCreateIndex() throws IOException {
        Path dbPath = tempDir.resolve("opt_fallback.db");
        try (DiskManager dm = new DiskManager(dbPath);
             BufferPoolManager bpm = new BufferPoolManager(8, dm)) {
            Catalog catalog = Catalog.open(bpm, dm);
            catalog.createTable("items", new Schema(List.of(
                    Column.notNull("id", DataType.INT),
                    Column.of("score", DataType.DOUBLE),
                    Column.varchar("big_text", 2048, true)
            )));
            IndexManager idxMgr = IndexManager.open(catalog);
            idxMgr.createIndex("idx_items_id", "items", 0);

            String[] fallbackQueries = {
                    "SELECT * FROM items;",
                    "SELECT * FROM items WHERE id != 5;",
                    "SELECT * FROM items WHERE id = 1 OR id = 2;",
                    "SELECT * FROM items WHERE NOT (id = 5);",
                    "SELECT * FROM items WHERE id IS NOT NULL;",
                    "SELECT * FROM items WHERE id = NULL;",
                    "SELECT * FROM items WHERE id + 1 = 5;",
                    "SELECT * FROM items WHERE id = 3.5;",
                    "SELECT * FROM items WHERE id = 5000000000;"
            };
            for (String sql : fallbackQueries) {
                PhysicalPlan plan = planner.plan(Parser.parseStatement(sql), catalog, idxMgr);
                boolean usesSeqScan = plan instanceof PhysicalPlan.SeqScanPlan
                        || (plan instanceof PhysicalPlan.FilterPlan f
                        && f.child() instanceof PhysicalPlan.SeqScanPlan);
                assertTrue(usesSeqScan, "Expected SeqScan fallback for: " + sql);
            }

            // CREATE INDEX planning validation
            assertThrows(PlanningException.class, () ->
                    planner.plan(Parser.parseStatement("CREATE INDEX idx_dup ON items (id);"), catalog, idxMgr));
            assertThrows(PlanningException.class, () ->
                    planner.plan(Parser.parseStatement("CREATE INDEX idx_items_id ON items (score);"), catalog, idxMgr));
            assertThrows(PlanningException.class, () ->
                    planner.plan(Parser.parseStatement("CREATE INDEX idx_big ON items (big_text);"), catalog, idxMgr));
            assertThrows(PlanningException.class, () ->
                    planner.plan(Parser.parseStatement("CREATE INDEX idx_missing ON items (nope);"), catalog, idxMgr));

            PhysicalPlan validCreate = planner.plan(
                    Parser.parseStatement("CREATE INDEX idx_score ON items (score);"),
                    catalog,
                    idxMgr
            );
            PhysicalPlan.CreateIndexPlan cip = assertInstanceOf(PhysicalPlan.CreateIndexPlan.class, validCreate);
            assertEquals("idx_score", cip.indexName());
            assertEquals(1, cip.columnIndex());
            assertInstanceOf(
                    PhysicalPlan.SeqScanPlan.class,
                    planner.plan(Parser.parseStatement("SELECT * FROM items;"), catalog)
            );
        }
    }
}
