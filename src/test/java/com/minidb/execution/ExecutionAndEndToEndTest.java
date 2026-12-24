package com.minidb.execution;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.StorageTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExecutionAndEndToEndTest {

    @TempDir
    Path tempDir;

    @Test
    void fullSqlScriptLifecyclePersistsAcrossDatabaseReopen() throws IOException {
        Path dbFile = tempDir.resolve("e2e.db");

        try (Database db = Database.open(dbFile, 4)) {
            List<ExecutionResult> results = db.executeScript("""
                    CREATE TABLE users (id INTEGER NOT NULL, name VARCHAR(64) NOT NULL, balance DOUBLE, active BOOL);
                    INSERT INTO users (id, name, balance, active) VALUES
                      (1, 'Alice', 100.5, TRUE),
                      (2, 'Bob', NULL, FALSE),
                      (3, 'Charlie', 50, NULL);
                    SELECT id, name, balance + 10 FROM users WHERE balance IS NOT NULL AND active = TRUE;
                    UPDATE users SET balance = balance * 2 WHERE id = 1 OR balance IS NULL;
                    DELETE FROM users WHERE active = FALSE;
                    SELECT * FROM users;
                    """);

            assertEquals(6, results.size());
            assertInstanceOf(DdlResult.class, results.get(0));
            assertEquals(3, assertInstanceOf(UpdateResult.class, results.get(1)).affectedRows());

            QueryResult q1 = assertInstanceOf(QueryResult.class, results.get(2));
            assertEquals(1, q1.rows().size());
            assertEquals("Alice", q1.rows().get(0).getValue("name").asString());
            assertEquals(110.5, q1.rows().get(0).getValue("expression_3").asDouble());

            // Bob's balance is NULL -> NULL * 2 = NULL; Alice becomes 201.0; 2 rows matched
            assertEquals(2, assertInstanceOf(UpdateResult.class, results.get(3)).affectedRows());
            // Only Bob has active = FALSE (Charlie has active = NULL -> not deleted)
            assertEquals(1, assertInstanceOf(UpdateResult.class, results.get(4)).affectedRows());

            QueryResult q2 = assertInstanceOf(QueryResult.class, results.get(5));
            assertEquals(2, q2.rows().size());
        }

        // Reopen database and verify persisted rows and widened Value types.
        try (Database reopened = Database.open(dbFile, 2)) {
            QueryResult q = assertInstanceOf(QueryResult.class, reopened.execute("SELECT * FROM users;"));
            assertEquals(2, q.rows().size());

            Tuple alice = q.rows().get(0);
            assertEquals(1, alice.getValue("id").asInt());
            assertEquals(201.0, alice.getValue("balance").asDouble());

            Tuple charlie = q.rows().get(1);
            assertEquals(3, charlie.getValue("id").asInt());
            // Widened INT 50 -> DOUBLE stored as exact DataType.DOUBLE
            assertEquals(DataType.DOUBLE, charlie.getValue("balance").getType());
            assertEquals(50.0, charlie.getValue("balance").asDouble());
            assertTrue(charlie.getValue("active").isNull());
        }
    }

    @Test
    void verifiesThreeValuedLogicAndMixedNumericComparisonsAndDoubleSpecials() throws IOException {
        Path dbFile = tempDir.resolve("logic_numeric.db");
        try (Database db = Database.open(dbFile)) {
            db.execute("CREATE TABLE t (i INT, b BIGINT, d DOUBLE, flag BOOLEAN);");
            db.execute("INSERT INTO t VALUES (10, 10, -0.0, NULL), (20, 25, 25.0, FALSE);");

            // Mixed INT/BIGINT/DOUBLE comparisons and -0.0 = +0.0 SQL equality
            QueryResult mixed = assertInstanceOf(QueryResult.class, db.execute(
                    "SELECT i = b, d < b, d = 0.0, TRUE AND flag, FALSE AND flag, TRUE OR flag, FALSE OR flag, NOT flag FROM t WHERE i = 10;"
            ));
            assertEquals(1, mixed.rows().size());
            Tuple r = mixed.rows().get(0);
            assertTrue(r.getValue(0).asBoolean());   // 10 = 10L
            assertTrue(r.getValue(1).asBoolean());   // -0.0 < 10L
            assertTrue(r.getValue(2).asBoolean());   // -0.0 = +0.0
            assertTrue(r.getValue(3).isNull());      // TRUE AND NULL -> NULL
            assertFalse(r.getValue(4).asBoolean());  // FALSE AND NULL -> FALSE
            assertTrue(r.getValue(5).asBoolean());   // TRUE OR NULL -> TRUE
            assertTrue(r.getValue(6).isNull());      // FALSE OR NULL -> NULL
            assertTrue(r.getValue(7).isNull());      // NOT NULL -> NULL

            // Short-circuit prevents division by zero on FALSE AND (...) and TRUE OR (...)
            QueryResult shortCircuit = assertInstanceOf(QueryResult.class, db.execute(
                    "SELECT FALSE AND (1 / 0 = 1), TRUE OR (1 / 0 = 1) FROM t WHERE i = 10;"
            ));
            assertFalse(shortCircuit.rows().get(0).getValue(0).asBoolean());
            assertTrue(shortCircuit.rows().get(0).getValue(1).asBoolean());

            // NaN IEEE-754 expression semantics (overflow to +Infinity, then Infinity - Infinity -> NaN)
            String bigDouble = "1" + "0".repeat(200) + ".0";
            db.execute("INSERT INTO t VALUES (30, 30, " + bigDouble + " * " + bigDouble + ", TRUE);");
            QueryResult nanCheck = assertInstanceOf(QueryResult.class, db.execute(
                    "SELECT (d - d) = (d - d), (d - d) != (d - d), d > 1.0 FROM t WHERE i = 30;"
            ));
            assertFalse(nanCheck.rows().get(0).getValue(0).asBoolean()); // NaN = NaN is FALSE
            assertTrue(nanCheck.rows().get(0).getValue(1).asBoolean());  // NaN != NaN is TRUE
            assertTrue(nanCheck.rows().get(0).getValue(2).asBoolean());  // +Infinity > 1.0
        }
    }

    @Test
    void numericWideningMaterializesExactStoredTypesAcrossReopen() throws IOException {
        Path dbFile = tempDir.resolve("widening.db");
        try (Database db = Database.open(dbFile)) {
            db.execute("CREATE TABLE w (i INT NOT NULL, b BIGINT NOT NULL, d DOUBLE NOT NULL);");
            db.execute("INSERT INTO w VALUES (42, 42, 42);");
            db.execute("UPDATE w SET d = b + 1;");
        }

        try (Database reopened = Database.open(dbFile)) {
            QueryResult res = assertInstanceOf(QueryResult.class, reopened.execute("SELECT i, b, d FROM w;"));
            Tuple row = res.rows().get(0);
            assertEquals(DataType.INT, row.getValue(0).getType());
            assertEquals(42, row.getValue(0).asInt());
            assertEquals(DataType.BIGINT, row.getValue(1).getType());
            assertEquals(42L, row.getValue(1).asLong());
            assertEquals(DataType.DOUBLE, row.getValue(2).getType());
            assertEquals(43.0, row.getValue(2).asDouble());
        }
    }

    @Test
    void enforcesCheckedIntegerArithmeticDivisionByZeroAndSimultaneousAndRelocatingUpdates() throws IOException {
        Path dbFile = tempDir.resolve("checked_update.db");
        try (Database db = Database.open(dbFile, 2)) {
            db.execute("CREATE TABLE nums (id INT NOT NULL, b BIGINT NOT NULL, txt VARCHAR(3000));");
            db.execute("INSERT INTO nums VALUES (1, -9223372036854775808, 'a'), (2, 10, 'b');");

            // Checked INT & BIGINT overflows and division by zero
            assertThrows(ExecutionException.class, () -> db.execute("SELECT 2147483647 + 1 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT -2147483648 - 1 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT -2147483648 / -1 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT - -2147483648 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT b / -1 FROM nums WHERE id = 1;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT -b FROM nums WHERE id = 1;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT 9223372036854775807 + 1 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT 1 / 0 FROM nums;"));
            assertThrows(ExecutionException.class, () -> db.execute("SELECT 1.0 / -0.0 FROM nums;"));

            // Simultaneous UPDATE swap (a = b, b = a)
            db.execute("CREATE TABLE swap (a INT NOT NULL, b INT NOT NULL);");
            db.execute("INSERT INTO swap VALUES (10, 20);");
            db.execute("UPDATE swap SET a = b, b = a;");
            QueryResult swapped = assertInstanceOf(QueryResult.class, db.execute("SELECT a, b FROM swap;"));
            assertEquals(20, swapped.rows().get(0).getValue("a").asInt());
            assertEquals(10, swapped.rows().get(0).getValue("b").asInt());

            // Multi-row INSERT fails atomically in validation if row 2 violates NOT NULL or VARCHAR maxLength
            assertThrows(ExecutionException.class, () -> db.execute(
                    "INSERT INTO swap VALUES (1, 2), (3, NULL + 1);"
            ));
            assertEquals(1, assertInstanceOf(QueryResult.class, db.execute("SELECT * FROM swap;")).rows().size());

            // Relocating UPDATE across pages does not double-update (Halloween problem check)
            db.execute("CREATE TABLE grow (k INT NOT NULL, pad VARCHAR(3000) NOT NULL);");
            String pad1500 = "x".repeat(1500);
            String pad2800 = "y".repeat(2800);
            db.execute("INSERT INTO grow VALUES (1, '" + pad1500 + "'), (2, '" + pad1500 + "');");
            UpdateResult upd = assertInstanceOf(UpdateResult.class, db.execute(
                    "UPDATE grow SET k = k + 10, pad = '" + pad2800 + "';"
            ));
            assertEquals(2, upd.affectedRows());
            QueryResult afterGrow = assertInstanceOf(QueryResult.class, db.execute("SELECT k FROM grow;"));
            assertEquals(
                    java.util.Set.of(11, 12),
                    afterGrow.rows().stream().map(t -> t.getValue("k").asInt()).collect(java.util.stream.Collectors.toSet())
            );
        }
    }

    @Test
    void guaranteesOperatorCloseAndPreservesPrimaryExceptionWhenOpenNextOrCloseFails() {
        AtomicBoolean closed = new AtomicBoolean(false);
        Operator failingOpen = new Operator() {
            @Override
            public void open() {
                throw new ExecutionException("open failed");
            }

            @Override
            public OperatorRow next() {
                return null;
            }

            @Override
            public void close() throws IOException {
                closed.set(true);
                throw new IOException("close also failed");
            }
        };

        ExecutionException ex = assertThrows(ExecutionException.class, () -> ExecutionEngine.drainOperator(failingOpen));
        assertTrue(closed.get());
        assertEquals(1, ex.getSuppressed().length);
        assertInstanceOf(IOException.class, ex.getSuppressed()[0]);

        // Also verify child cleanup when next() fails mid-stream inside FilterOperator / ProjectOperator.
        AtomicBoolean childClosed = new AtomicBoolean(false);
        Operator failingNextChild = new Operator() {
            @Override
            public void open() {
            }

            @Override
            public OperatorRow next() {
                throw new ExecutionException("next failed");
            }

            @Override
            public void close() {
                childClosed.set(true);
            }
        };
        FilterOperator filter = new FilterOperator(
                failingNextChild,
                new com.minidb.planner.BoundExpression.BoundLiteral(Value.ofBoolean(true))
        );
        assertThrows(ExecutionException.class, () -> ExecutionEngine.drainOperator(filter));
        assertTrue(childClosed.get());
    }

    @Test
    void databaseOpenCleanupAndCloseRetryPreserveDiskManager() throws IOException {
        // Failed open() on corrupted file cleans up DiskManager handle cleanly.
        Path corruptDb = tempDir.resolve("corrupt.db");
        byte[] corrupt = new byte[123];
        corrupt[0] = 1; // an all-zero incomplete page would be repaired instead
        Files.write(corruptDb, corrupt);
        assertThrows(IOException.class, () -> Database.open(corruptDb));
        assertTrue(Files.deleteIfExists(corruptDb));

        // Failed Database.close() keeps DiskManager open and succeeds on retry.
        Path retryDb = tempDir.resolve("retry_close.db");
        StorageTestSupport.FaultController faults = new StorageTestSupport.FaultController();
        DiskManager dm = new DiskManager(retryDb);
        BufferPoolManager bpm = StorageTestSupport.newFaultyBufferPool(4, dm, faults);
        Catalog catalog = Catalog.open(bpm, dm);
        Database db = new Database(dm, bpm, catalog);

        db.execute("CREATE TABLE items (id INT NOT NULL);");
        db.execute("INSERT INTO items VALUES (7);");

        faults.failFlushes = true;
        assertThrows(IOException.class, db::close);
        assertFalse(db.isClosed());
        assertFalse(dm.isClosed());

        faults.reset();
        db.close();
        assertTrue(db.isClosed());
        assertTrue(dm.isClosed());

        // Idempotent second close and post-close rejection.
        db.close();
        assertThrows(IllegalStateException.class, () -> db.execute("SELECT * FROM items;"));

        try (Database reopened = Database.open(retryDb)) {
            QueryResult q = assertInstanceOf(QueryResult.class, reopened.execute("SELECT id FROM items;"));
            assertEquals(7, q.rows().get(0).getValue("id").asInt());
        }
    }
}
