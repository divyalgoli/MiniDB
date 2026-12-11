package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.RID;
import com.minidb.index.IndexInfo;
import com.minidb.index.IndexKey;
import com.minidb.planner.PhysicalPlan;
import com.minidb.planner.Planner;
import com.minidb.sql.Parser;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptimizerAndIndexScanTest {

    @TempDir
    Path tempDir;

    @Test
    void sqlLifecycleCreateIndexDmlAndReopenMatchesSeqScan() throws IOException {
        Path dbPath = tempDir.resolve("index_lifecycle.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("""
                    CREATE TABLE users (
                        id INT NOT NULL,
                        age INT,
                        name VARCHAR(128)
                    );
                    """);
            db.execute("INSERT INTO users VALUES (1, 25, 'Alice'), (2, 30, 'Bob'), (3, NULL, 'Carol'), (4, 25, 'Dave');");
            DdlResult idxRes = (DdlResult) db.execute("CREATE INDEX idx_users_age ON users (age);");
            assertTrue(idxRes.message().contains("idx_users_age"));

            // Verify Optimizer chooses IndexScanPlan cleanly.
            PhysicalPlan.ProjectPlan proj = assertInstanceOf(
                    PhysicalPlan.ProjectPlan.class,
                    db.plan("SELECT id, name FROM users WHERE age = 25;")
            );
            assertInstanceOf(PhysicalPlan.IndexScanPlan.class, proj.child());

            // Insert new row after index creation + update relocated VARCHAR + delete existing row.
            db.execute("INSERT INTO users VALUES (5, 25, 'Eve');");
            db.execute("UPDATE users SET age = 40, name = 'Robert_Extended_Name_For_Relocation_Test' WHERE age = 30;");
            db.execute("DELETE FROM users WHERE age = 25 AND id = 4;");

            assertPlanAndParity(db, "SELECT id, name FROM users WHERE age = 25;");
            assertPlanAndParity(db, "SELECT id, name FROM users WHERE age >= 25 AND age <= 40;");
            assertPlanAndParity(db, "SELECT id, name FROM users WHERE age IS NULL;");
        }

        // Reopen database and verify index metadata & data survived cleanly.
        try (Database reopened = Database.open(dbPath)) {
            assertEquals(1, reopened.getIndexManager().getUsableIndexesForTable(
                    reopened.getTable("users").orElseThrow().tableId()).size());
            assertPlanAndParity(reopened, "SELECT id, name FROM users WHERE age = 25;");
            assertPlanAndParity(reopened, "SELECT id, name FROM users WHERE age = 40;");
        }
    }

    @Test
    void unicodeDoubleSignAndWideningParityBetweenIndexScanAndSeqScan() throws IOException {
        Path dbPath = tempDir.resolve("parity_unicode_numeric.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("""
                    CREATE TABLE mixed (
                        id BIGINT NOT NULL,
                        score DOUBLE,
                        tag VARCHAR(32)
                    );
                    """);
            db.execute("""
                    INSERT INTO mixed VALUES
                        (10, -0.0, '\uD83D\uDE00'),
                        (20, +0.0, '\uE000'),
                        (30, NULL, NULL),
                        (40, 12.5, 'alpha'),
                        (50, 100.0, 'beta');
                    """);
            db.execute("CREATE INDEX idx_mixed_id ON mixed (id);");
            db.execute("CREATE INDEX idx_mixed_score ON mixed (score);");
            db.execute("CREATE INDEX idx_mixed_tag ON mixed (tag);");

            // INT literal on BIGINT column, negative zero normalization, supplementary Unicode comparison
            assertPlanAndParity(db, "SELECT id FROM mixed WHERE id >= 20 AND id < 50;");
            assertPlanAndParity(db, "SELECT id FROM mixed WHERE score = -0.0;");
            assertPlanAndParity(db, "SELECT id FROM mixed WHERE score >= 0 AND score <= 100;");
            assertPlanAndParity(db, "SELECT id, tag FROM mixed WHERE tag > '\uD83D\uDE00' AND tag <= '\uE000';");
            assertPlanAndParity(db, "SELECT id FROM mixed WHERE tag >= '\uD83D\uDE00';");
        }
    }

    @Test
    void partialDmlFailureDisablesAffectedTableWhileOtherTablesKeepWorking() throws IOException {
        Path dbPath = tempDir.resolve("fail_stop_table.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE a (id INT NOT NULL, v INT);");
            db.execute("CREATE TABLE b (id INT NOT NULL);");
            db.execute("INSERT INTO a VALUES (1, 10), (2, 20);");
            db.execute("INSERT INTO b VALUES (100);");
            db.execute("CREATE INDEX idx_a ON a (id);");

            int aTableId = db.getTable("a").orElseThrow().tableId();
            db.getIndexManager().setMaintenanceHook((tid, op) -> {
                if (tid == aTableId && "DELETE".equals(op)) {
                    throw new IOException("Simulated disk write error during DELETE index maintenance");
                }
            });

            assertThrows(IOException.class, () -> db.execute("DELETE FROM a WHERE id = 1;"));

            // Every operation on affected table 'a' must fail-stop, including plain SeqScan SELECT.
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a;"));
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a WHERE v = 20;"));
            assertThrows(IllegalStateException.class, () -> db.execute("INSERT INTO a VALUES (3, 30);"));
            assertThrows(IllegalStateException.class, () -> db.execute("UPDATE a SET v = 99 WHERE id = 2;"));
            assertThrows(IllegalStateException.class, () -> db.execute("DELETE FROM a WHERE v = 20;"));
            assertThrows(IllegalStateException.class, () -> db.execute("CREATE INDEX idx_a_v ON a (v);"));

            // Unrelated table 'b' remains fully usable.
            db.execute("INSERT INTO b VALUES (200);");
            QueryResult bRes = (QueryResult) db.execute("SELECT id FROM b WHERE id = 200;");
            assertEquals(1, bRes.rows().size());
            assertEquals(200, bRes.rows().getFirst().getValue(0).asInt());
        }
    }

    @Test
    void backwardCompatibilityWithLegacyDatabaseWithoutIndexes() throws IOException {
        Path legacyPath = tempDir.resolve("legacy_phase3.db");
        // Create database via Phase 3/4 Catalog + TableHeap APIs without ever touching IndexManager.
        try (DiskManager dm = new DiskManager(legacyPath);
             BufferPoolManager bpm = new BufferPoolManager(8, dm)) {
            Catalog cat = Catalog.open(bpm, dm);
            cat.createTable("legacy", new Schema(List.of(
                    Column.notNull("id", DataType.INT),
                    Column.varchar("label", 32, true)
            )));
            var table = cat.getTable("legacy").orElseThrow();
            table.tableHeap().insertTuple(Tuple.of(table.schema(),
                    com.minidb.catalog.Value.ofInt(11), com.minidb.catalog.Value.ofVarchar("eleven")));
            bpm.close();
        }

        // Open with Database.open(), verify zero indexes, run SELECT, lazily CREATE INDEX, and reopen.
        try (Database db = Database.open(legacyPath)) {
            int tableId = db.getTable("legacy").orElseThrow().tableId();
            assertTrue(db.getIndexManager().getUsableIndexesForTable(tableId).isEmpty());

            QueryResult res = (QueryResult) db.execute("SELECT label FROM legacy WHERE id = 11;");
            assertEquals("eleven", res.rows().getFirst().getValue(0).asString());

            db.execute("CREATE INDEX idx_legacy_id ON legacy (id);");
            assertInstanceOf(
                    PhysicalPlan.IndexScanPlan.class,
                    assertInstanceOf(PhysicalPlan.ProjectPlan.class,
                            db.plan("SELECT label FROM legacy WHERE id = 11;")).child()
            );
        }

        try (Database reopened = Database.open(legacyPath)) {
            QueryResult res = (QueryResult) reopened.execute("SELECT label FROM legacy WHERE id = 11;");
            assertEquals(1, res.rows().size());
            assertEquals("eleven", res.rows().getFirst().getValue(0).asString());
        }
    }

    @Test
    void benchmarkIndexScanVsSeqScanOnFiveThousandRows() throws IOException {
        Path dbPath = tempDir.resolve("benchmark_5000.db");
        try (Database db = Database.open(dbPath, 32)) {
            db.execute("CREATE TABLE bench (id INT NOT NULL, payload VARCHAR(64) NOT NULL);");
            ExecutionEngine rawEngine = new ExecutionEngine(db.getCatalog(), db.getIndexManager());
            Planner rawPlanner = new Planner();

            for (int start = 0; start < 5000; start += 250) {
                StringBuilder sb = new StringBuilder("INSERT INTO bench VALUES ");
                for (int i = 0; i < 250; i++) {
                    int id = (start + i) * 3 % 5000; // pseudo-shuffled insertion order
                    if (i > 0) {
                        sb.append(", ");
                    }
                    sb.append("(").append(id).append(", 'row_").append(id).append("_padding_data')");
                }
                sb.append(";");
                db.execute(sb.toString());
            }
            db.execute("CREATE INDEX idx_bench_id ON bench (id);");

            String pointSql = "SELECT id, payload FROM bench WHERE id = 3750;";
            String rangeSql = "SELECT id, payload FROM bench WHERE id >= 2000 AND id < 2025;";

            PhysicalPlan seqPointPlan = rawPlanner.plan(Parser.parseStatement(pointSql), db.getCatalog(), null);
            PhysicalPlan idxPointPlan = db.plan(pointSql);
            assertInstanceOf(PhysicalPlan.IndexScanPlan.class,
                    assertInstanceOf(PhysicalPlan.ProjectPlan.class, idxPointPlan).child());

            PhysicalPlan seqRangePlan = rawPlanner.plan(Parser.parseStatement(rangeSql), db.getCatalog(), null);
            PhysicalPlan idxRangePlan = db.plan(rangeSql);
            assertInstanceOf(PhysicalPlan.IndexScanPlan.class,
                    assertInstanceOf(PhysicalPlan.ProjectPlan.class, idxRangePlan).child());

            // Warm-up passes so JIT/buffer pool state are stabilized
            for (int w = 0; w < 3; w++) {
                assertEquals(1, ((QueryResult) rawEngine.execute(seqPointPlan)).rows().size());
                assertEquals(1, ((QueryResult) rawEngine.execute(idxPointPlan)).rows().size());
            }

            long seqPointStart = System.nanoTime();
            QueryResult seqPointRes = null;
            for (int r = 0; r < 10; r++) {
                seqPointRes = (QueryResult) rawEngine.execute(seqPointPlan);
            }
            long seqPointNs = (System.nanoTime() - seqPointStart) / 10;

            long idxPointStart = System.nanoTime();
            QueryResult idxPointRes = null;
            for (int r = 0; r < 10; r++) {
                idxPointRes = (QueryResult) rawEngine.execute(idxPointPlan);
            }
            long idxPointNs = (System.nanoTime() - idxPointStart) / 10;

            long seqRangeStart = System.nanoTime();
            QueryResult seqRangeRes = null;
            for (int r = 0; r < 10; r++) {
                seqRangeRes = (QueryResult) rawEngine.execute(seqRangePlan);
            }
            long seqRangeNs = (System.nanoTime() - seqRangeStart) / 10;

            long idxRangeStart = System.nanoTime();
            QueryResult idxRangeRes = null;
            for (int r = 0; r < 10; r++) {
                idxRangeRes = (QueryResult) rawEngine.execute(idxRangePlan);
            }
            long idxRangeNs = (System.nanoTime() - idxRangeStart) / 10;

            assertEquals(normalizeRows(seqPointRes), normalizeRows(idxPointRes));
            assertEquals(25, seqRangeRes.rows().size());
            assertEquals(normalizeRows(seqRangeRes), normalizeRows(idxRangeRes));

            System.out.printf(
                    "BENCHMARK 5000 rows (pool=32): Point SeqScan=%.3f ms, IndexScan=%.3f ms; Range(25) SeqScan=%.3f ms, IndexScan=%.3f ms%n",
                    seqPointNs / 1_000_000.0,
                    idxPointNs / 1_000_000.0,
                    seqRangeNs / 1_000_000.0,
                    idxRangeNs / 1_000_000.0
            );
        }
    }

    @Test
    void missingIndexEntryDetectedDuringUpdateMarksAllTableIndexesUnusable() throws IOException {
        Path dbPath = tempDir.resolve("missing_entry_update.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE a (id INT NOT NULL, v INT);");
            db.execute("CREATE TABLE b (id INT NOT NULL);");
            db.execute("INSERT INTO a VALUES (1, 10), (2, 20);");
            db.execute("INSERT INTO b VALUES (100);");
            db.execute("CREATE INDEX idx_a_id ON a (id);");
            db.execute("CREATE INDEX idx_a_v ON a (v);");

            int aTableId = db.getTable("a").orElseThrow().tableId();
            IndexInfo idxAId = db.getIndexManager().getIndex("idx_a_id").orElseThrow();
            IndexInfo idxAV = db.getIndexManager().getIndex("idx_a_v").orElseThrow();

            // Inject logical inconsistency by removing expected entry for id=1 from idx_a_id.
            List<RID> rids = idxAId.tree().search(IndexKey.of(Value.ofInt(1)));
            assertEquals(1, rids.size());
            assertTrue(idxAId.tree().delete(IndexKey.of(Value.ofInt(1)), rids.getFirst()));

            // Update located via idx_a_v tries to delete oldKey=1 from idx_a_id and detects the missing entry.
            IllegalStateException ex = assertThrows(
                    IllegalStateException.class,
                    () -> db.execute("UPDATE a SET v = 99 WHERE v = 10;")
            );
            assertTrue(ex.getMessage().contains("idx_a_id"));
            assertTrue(db.getIndexManager().isTableInconsistent(aTableId));
            assertFalse(idxAId.isUsable());
            assertFalse(idxAV.isUsable());

            // Subsequent SELECT (including SeqScan) and DML on affected table fail; unrelated table stays healthy.
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a;"));
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a WHERE v = 20;"));
            assertThrows(IllegalStateException.class, () -> db.execute("INSERT INTO a VALUES (3, 30);"));
            assertThrows(IllegalStateException.class, () -> db.execute("DELETE FROM a WHERE id = 2;"));

            db.execute("INSERT INTO b VALUES (200);");
            QueryResult bRes = (QueryResult) db.execute("SELECT id FROM b WHERE id = 200;");
            assertEquals(1, bRes.rows().size());
            assertEquals(200, bRes.rows().getFirst().getValue(0).asInt());
        }
    }

    @Test
    void missingIndexEntryDetectedDuringDeleteMarksAllTableIndexesUnusable() throws IOException {
        Path dbPath = tempDir.resolve("missing_entry_delete.db");
        try (Database db = Database.open(dbPath)) {
            db.execute("CREATE TABLE a (id INT NOT NULL, v INT);");
            db.execute("CREATE TABLE b (id INT NOT NULL);");
            db.execute("INSERT INTO a VALUES (1, 10), (2, 20);");
            db.execute("INSERT INTO b VALUES (100);");
            db.execute("CREATE INDEX idx_a_id ON a (id);");
            db.execute("CREATE INDEX idx_a_v ON a (v);");

            int aTableId = db.getTable("a").orElseThrow().tableId();
            IndexInfo idxAId = db.getIndexManager().getIndex("idx_a_id").orElseThrow();
            IndexInfo idxAV = db.getIndexManager().getIndex("idx_a_v").orElseThrow();

            // Inject logical inconsistency by removing expected entry for id=1 from idx_a_id.
            List<RID> rids = idxAId.tree().search(IndexKey.of(Value.ofInt(1)));
            assertEquals(1, rids.size());
            assertTrue(idxAId.tree().delete(IndexKey.of(Value.ofInt(1)), rids.getFirst()));

            // Delete located via idx_a_v tries to delete oldKey=1 from idx_a_id and detects the missing entry.
            IllegalStateException ex = assertThrows(
                    IllegalStateException.class,
                    () -> db.execute("DELETE FROM a WHERE v = 10;")
            );
            assertTrue(ex.getMessage().contains("idx_a_id"));
            assertTrue(db.getIndexManager().isTableInconsistent(aTableId));
            assertFalse(idxAId.isUsable());
            assertFalse(idxAV.isUsable());

            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a;"));
            assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM a WHERE v = 20;"));
            assertThrows(IllegalStateException.class, () -> db.execute("INSERT INTO a VALUES (3, 30);"));
            assertThrows(IllegalStateException.class, () -> db.execute("UPDATE a SET v = 25 WHERE id = 2;"));

            db.execute("INSERT INTO b VALUES (200);");
            QueryResult bRes = (QueryResult) db.execute("SELECT id FROM b WHERE id = 200;");
            assertEquals(1, bRes.rows().size());
            assertEquals(200, bRes.rows().getFirst().getValue(0).asInt());
        }
    }

    private static void assertPlanAndParity(Database db, String sql) throws IOException {
        Planner rawPlanner = new Planner();
        ExecutionEngine rawEngine = new ExecutionEngine(db.getCatalog(), db.getIndexManager());
        PhysicalPlan seqPlan = rawPlanner.plan(Parser.parseStatement(sql), db.getCatalog(), null);
        QueryResult expected = (QueryResult) rawEngine.execute(seqPlan);
        QueryResult actual = (QueryResult) db.execute(sql);
        assertEquals(expected.schema(), actual.schema(), "Schema mismatch for: " + sql);
        assertEquals(normalizeRows(expected), normalizeRows(actual), "Row mismatch for: " + sql);
    }

    private static List<String> normalizeRows(QueryResult res) {
        return res.rows().stream()
                .map(Tuple::toString)
                .sorted(Comparator.naturalOrder())
                .toList();
    }
}
