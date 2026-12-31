package com.minidb.gui.session;

import com.minidb.catalog.DataType;
import com.minidb.execution.Database;
import com.minidb.tx.TransactionState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabaseSessionTest {

    @TempDir
    Path tempDir;

    @Test
    void openExecuteMetadataSnapshotAndCloseLifecycle() throws Exception {
        Path dbPath = tempDir.resolve("studio_session.db");

        try (DatabaseSession session = new DatabaseSession()) {
            CatalogSnapshot.OpenResult openRes = session.open(dbPath).get(10, TimeUnit.SECONDS);
            assertEquals(dbPath.toAbsolutePath().normalize(), openRes.databasePath());
            assertTrue(openRes.catalog().databaseOpen());
            assertTrue(openRes.catalog().tables().isEmpty());

            StatementOutcome createRes = session.execute(
                    "CREATE TABLE users (id INT NOT NULL, name VARCHAR(32) NULL);"
            ).get(10, TimeUnit.SECONDS);
            assertInstanceOf(StatementOutcome.DdlOutcome.class, createRes);

            session.execute("CREATE INDEX idx_users_id ON users (id);").get(10, TimeUnit.SECONDS);
            StatementOutcome insertRes = session.execute(
                    "INSERT INTO users VALUES (1, 'Alice'), (2, NULL);"
            ).get(10, TimeUnit.SECONDS);
            assertEquals(2, assertInstanceOf(StatementOutcome.UpdateOutcome.class, insertRes).affectedRows());

            StatementOutcome queryRes = session.execute("SELECT id, name FROM users;").get(10, TimeUnit.SECONDS);
            StatementOutcome.ResultGridSnapshot grid =
                    assertInstanceOf(StatementOutcome.QueryOutcome.class, queryRes).grid();
            assertEquals(2, grid.columnCount());
            assertEquals(2, grid.rowCount());
            assertEquals("1", grid.rows().get(0).get(0));
            assertEquals("Alice", grid.rows().get(0).get(1));
            assertNull(grid.rows().get(1).get(1));
            assertThrows(UnsupportedOperationException.class, () -> grid.rows().get(0).set(0, "mutated"));

            CatalogSnapshot snap = session.refreshMetadata().get(10, TimeUnit.SECONDS);
            assertEquals(1, snap.tables().size());
            CatalogSnapshot.TableSnapshot tbl = snap.tables().getFirst();
            assertEquals("users", tbl.name());
            assertEquals(2, tbl.columns().size());
            assertEquals(DataType.INT, tbl.columns().get(0).type());
            assertEquals(1, tbl.indexes().size());
            assertEquals("idx_users_id", tbl.indexes().getFirst().name());
            assertTrue(tbl.indexesConsistent());

            session.closeDatabase().get(10, TimeUnit.SECONDS);
            assertFalse(session.refreshMetadata().get(10, TimeUnit.SECONDS).databaseOpen());
        }

        // Reopen directly after session released the database file lock to prove clean persistence & unlock.
        try (Database verify = Database.open(dbPath)) {
            assertEquals(1, verify.listTables().size());
        }
    }

    @Test
    void preservesTransactionThreadAffinityAcrossDistinctCallerThreads() throws Exception {
        Path dbPath = tempDir.resolve("tx_affinity.db");

        try (DatabaseSession session = new DatabaseSession();
             ExecutorService callers = Executors.newFixedThreadPool(2)) {
            session.open(dbPath).get(10, TimeUnit.SECONDS);
            session.execute("CREATE TABLE items (id INT NOT NULL, qty INT NOT NULL);").get(10, TimeUnit.SECONDS);

            // Caller thread A starts transaction; caller thread B inserts; caller thread A rolls back.
            callers.submit(() -> session.execute("BEGIN;").join()).get(10, TimeUnit.SECONDS);
            callers.submit(() -> session.execute("INSERT INTO items VALUES (1, 10);").join()).get(10, TimeUnit.SECONDS);

            CatalogSnapshot.TransactionStatusSnapshot active =
                    session.getTransactionStatus().get(10, TimeUnit.SECONDS);
            assertTrue(active.active());
            assertTrue(active.explicit());
            assertEquals(TransactionState.ACTIVE, active.state());

            callers.submit(() -> session.execute("ROLLBACK;").join()).get(10, TimeUnit.SECONDS);
            assertFalse(session.getTransactionStatus().get(10, TimeUnit.SECONDS).active());
            StatementOutcome.QueryOutcome afterRollback = assertInstanceOf(
                    StatementOutcome.QueryOutcome.class,
                    session.execute("SELECT id FROM items;").get(10, TimeUnit.SECONDS)
            );
            assertEquals(0, afterRollback.grid().rowCount());

            // Now repeat with COMMIT across separate caller submissions.
            callers.submit(() -> session.execute("BEGIN;").join()).get(10, TimeUnit.SECONDS);
            callers.submit(() -> session.execute("INSERT INTO items VALUES (2, 20);").join()).get(10, TimeUnit.SECONDS);
            callers.submit(() -> session.execute("COMMIT;").join()).get(10, TimeUnit.SECONDS);

            StatementOutcome.QueryOutcome afterCommit = assertInstanceOf(
                    StatementOutcome.QueryOutcome.class,
                    session.execute("SELECT id FROM items;").get(10, TimeUnit.SECONDS)
            );
            assertEquals(1, afterCommit.grid().rowCount());
            assertEquals("2", afterCommit.grid().rows().getFirst().getFirst());
        }
    }

    @Test
    void activeTransactionProtectsCloseAndSwitchWithoutImplicitCommit() throws Exception {
        Path db1 = tempDir.resolve("db1.db");
        Path db2 = tempDir.resolve("db2.db");

        try (DatabaseSession session = new DatabaseSession()) {
            session.open(db1).get(10, TimeUnit.SECONDS);
            session.execute("CREATE TABLE t (id INT NOT NULL);").get(10, TimeUnit.SECONDS);

            session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
            session.execute("INSERT INTO t VALUES (42);").get(10, TimeUnit.SECONDS);

            // Normal close & switch refuse while an active transaction exists.
            CompletionException closeEx = assertThrows(
                    CompletionException.class,
                    () -> session.closeDatabase().join()
            );
            assertInstanceOf(IllegalStateException.class, closeEx.getCause());

            CompletionException switchEx = assertThrows(
                    CompletionException.class,
                    () -> session.switchDatabase(db2, false).join()
            );
            assertInstanceOf(IllegalStateException.class, switchEx.getCause());

            // Explicit rollback-and-switch succeeds cleanly without committing row 42.
            CatalogSnapshot.OpenResult switched =
                    session.switchDatabase(db2, true).get(10, TimeUnit.SECONDS);
            assertEquals(db2.toAbsolutePath().normalize(), switched.databasePath());

            // Reopening db1 on the same session closes db2 cleanly and verifies row 42 was NOT implicitly committed.
            CatalogSnapshot.OpenResult reopenedDb1 =
                    session.switchDatabase(db1, false).get(10, TimeUnit.SECONDS);
            assertEquals(1, reopenedDb1.catalog().tables().size());
            StatementOutcome.QueryOutcome q = assertInstanceOf(
                    StatementOutcome.QueryOutcome.class,
                    session.execute("SELECT id FROM t;").get(10, TimeUnit.SECONDS)
            );
            assertEquals(0, q.grid().rowCount());

            // File-lock check: attempting to open db1 outside session while session holds it fails cleanly.
            assertThrows(IOException.class, () -> Database.open(db1));

            // Rollback + close releases lock so reopening outside session succeeds.
            session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
            session.execute("INSERT INTO t VALUES (99);").get(10, TimeUnit.SECONDS);
            session.rollbackTransaction().get(10, TimeUnit.SECONDS);
            session.closeDatabase().get(10, TimeUnit.SECONDS);
        }

        try (Database check = Database.open(db1)) {
            assertEquals(1, check.listTables().size());
        }
    }

    @Test
    void partialScriptResultsSurviveLaterStatementFailure() throws Exception {
        Path dbPath = tempDir.resolve("partial_script.db");

        try (DatabaseSession session = new DatabaseSession()) {
            session.open(dbPath).get(10, TimeUnit.SECONDS);
            ScriptExecutionReport report = session.executeScript("""
                    CREATE TABLE logs (id INT NOT NULL, msg VARCHAR(32));
                    INSERT INTO logs VALUES (1, 'ok');
                    SELECT id, msg FROM logs;
                    SELECT * FROM missing_table;
                    INSERT INTO logs VALUES (2, 'skipped');
                    """).get(10, TimeUnit.SECONDS);

            assertFalse(report.isSuccess());
            assertTrue(report.failureOptional().isPresent());
            assertEquals(3, report.outcomes().size());
            assertInstanceOf(StatementOutcome.DdlOutcome.class, report.outcomes().get(0));
            assertEquals(1, assertInstanceOf(StatementOutcome.UpdateOutcome.class, report.outcomes().get(1)).affectedRows());
            assertEquals(1, assertInstanceOf(StatementOutcome.QueryOutcome.class, report.outcomes().get(2)).grid().rowCount());
            assertEquals(1, report.catalog().tables().size());
        }
    }

    @Test
    void shutdownClosesResourcesAndRejectsSubsequentSubmissions() throws Exception {
        Path dbPath = tempDir.resolve("shutdown_test.db");
        DatabaseSession session = new DatabaseSession();

        session.open(dbPath).get(10, TimeUnit.SECONDS);
        session.execute("CREATE TABLE items (id INT NOT NULL);").get(10, TimeUnit.SECONDS);
        session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
        session.execute("INSERT INTO items VALUES (7);").get(10, TimeUnit.SECONDS);

        // Shutdown with rollbackActiveTransaction=true discards uncommitted work, closes DB, and stops worker.
        session.shutdown(true).get(10, TimeUnit.SECONDS);
        assertTrue(session.isShutdown());
        // Idempotent second shutdown succeeds.
        session.shutdown(true).get(10, TimeUnit.SECONDS);

        CompletionException afterShutdown = assertThrows(
                CompletionException.class,
                () -> session.execute("SELECT * FROM items;").join()
        );
        assertInstanceOf(IllegalStateException.class, afterShutdown.getCause());

        // Verify database file lock was released and uncommitted insert (7) was rolled back.
        try (Database check = Database.open(dbPath)) {
            var q = (com.minidb.execution.QueryResult) check.execute("SELECT id FROM items;");
            assertEquals(List.of(), q.rows());
        }
    }

    @Test
    void executeStatementReportEnforcesSingleStatementAndRefreshesMetadata() throws Exception {
        Path dbPath = tempDir.resolve("single_report.db");

        try (DatabaseSession session = new DatabaseSession()) {
            session.open(dbPath).get(10, TimeUnit.SECONDS);

            ScriptExecutionReport ddl = session.executeStatementReport(
                    "CREATE TABLE metrics (id INT NOT NULL, val DOUBLE);"
            ).get(10, TimeUnit.SECONDS);
            assertTrue(ddl.isSuccess());
            assertEquals(1, ddl.outcomes().size());
            assertInstanceOf(StatementOutcome.DdlOutcome.class, ddl.outcomes().getFirst());
            assertEquals(1, ddl.catalog().tables().size());

            ScriptExecutionReport begin = session.executeStatementReport("BEGIN;").get(10, TimeUnit.SECONDS);
            assertTrue(begin.isSuccess());
            assertTrue(begin.catalog().transaction().active());
            assertTrue(begin.catalog().transaction().explicit());

            ScriptExecutionReport multiError = session.executeStatementReport(
                    "INSERT INTO metrics VALUES (1, 2.5); INSERT INTO metrics VALUES (2, 3.5);"
            ).get(10, TimeUnit.SECONDS);
            assertFalse(multiError.isSuccess());
            assertEquals(0, multiError.outcomes().size());
            assertTrue(multiError.catalog().transaction().active());

            session.executeStatementReport("ROLLBACK;").get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void shutdownClosesDatabaseAndReleasesLockWhenRollbackFailsWithFailStop() throws Exception {
        Path dbPath = tempDir.resolve("shutdown_rollback_failstop.db");
        DatabaseSession session = new DatabaseSession(
                db -> {
                    db.getTransactionManager().addRollbackReconciler((tx, full) -> {
                        throw new IOException("simulated reconciler rollback failure");
                    });
                    db.execute("ROLLBACK;");
                },
                Database::close
        );

        session.open(dbPath).get(10, TimeUnit.SECONDS);
        session.execute("CREATE TABLE t (id INT NOT NULL);").get(10, TimeUnit.SECONDS);
        session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
        session.execute("INSERT INTO t VALUES (42);").get(10, TimeUnit.SECONDS);

        CompletionException shutdownEx = assertThrows(
                CompletionException.class,
                () -> session.shutdown(true).join()
        );
        IOException root = assertInstanceOf(IOException.class, shutdownEx.getCause());
        assertTrue(root.getMessage().contains("simulated reconciler rollback failure"));
        assertTrue(session.isShutdown());

        // File lock must have been released cleanly despite rollback failure, and uncommitted row recovered away.
        try (Database check = Database.open(dbPath)) {
            var q = (com.minidb.execution.QueryResult) check.execute("SELECT id FROM t;");
            assertEquals(List.of(), q.rows());
        }
    }

    @Test
    void failedRollbackAndFailedClosePreservesSuppressedCloseErrorAndRetryability() throws Exception {
        Path dbPath = tempDir.resolve("rollback_and_close_fail.db");
        boolean[] allowClose = {false};
        DatabaseSession session = new DatabaseSession(
                db -> {
                    if (!allowClose[0]) {
                        throw new IOException("primary rollback failure");
                    }
                    db.execute("ROLLBACK;");
                },
                db -> {
                    if (!allowClose[0]) {
                        throw new IOException("secondary close failure");
                    }
                    db.close();
                }
        );

        try {
            session.open(dbPath).get(10, TimeUnit.SECONDS);
            session.execute("CREATE TABLE t (id INT NOT NULL);").get(10, TimeUnit.SECONDS);
            session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
            session.execute("INSERT INTO t VALUES (1);").get(10, TimeUnit.SECONDS);

            CompletionException closeEx = assertThrows(
                    CompletionException.class,
                    () -> session.closeDatabase(true).join()
            );
            IOException primary = assertInstanceOf(IOException.class, closeEx.getCause());
            assertEquals("primary rollback failure", primary.getMessage());
            assertEquals(1, primary.getSuppressed().length);
            assertEquals("secondary close failure", primary.getSuppressed()[0].getMessage());

            // Database and lock remain held while unclosed, so retry succeeds once healthy cleanup runs.
            assertThrows(IOException.class, () -> Database.open(dbPath));

            allowClose[0] = true;
            session.closeDatabase(true).get(10, TimeUnit.SECONDS);
            assertFalse(session.refreshMetadata().get(10, TimeUnit.SECONDS).databaseOpen());
        } finally {
            allowClose[0] = true;
            session.close();
        }

        try (Database check = Database.open(dbPath)) {
            assertEquals(1, check.listTables().size());
        }
    }

    @Test
    void createDatabaseInitializesFreshDatabaseAndProtectsExistingOrInvalidTargets() throws Exception {
        Path existingDb = tempDir.resolve("existing.db");
        try (Database seed = Database.open(existingDb)) {
            seed.execute("CREATE TABLE keep_me (id INT NOT NULL);");
        }
        byte[] originalDbBytes = Files.readAllBytes(existingDb);

        Path walOnlyTarget = tempDir.resolve("wal_only.db");
        Files.writeString(tempDir.resolve("wal_only.db.wal"), "orphan-wal", StandardCharsets.UTF_8);

        Path lockOnlyTarget = tempDir.resolve("lock_only.db");
        Files.writeString(tempDir.resolve("lock_only.db.lock"), "", StandardCharsets.UTF_8);

        Path missingDirTarget = tempDir.resolve("no_such_dir").resolve("brand_new.db");
        Path freshDb = tempDir.resolve("fresh_created.db");

        try (DatabaseSession session = new DatabaseSession()) {
            // 1. Refuse existing .db without overwriting it.
            CompletionException existsEx = assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(existingDb, false).join()
            );
            assertInstanceOf(FileAlreadyExistsException.class, existsEx.getCause());
            assertEquals(originalDbBytes.length, Files.readAllBytes(existingDb).length);

            // 2. Refuse orphan .wal or .lock sidecar collisions.
            CompletionException walEx = assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(walOnlyTarget, false).join()
            );
            assertInstanceOf(FileAlreadyExistsException.class, walEx.getCause());
            assertFalse(Files.exists(walOnlyTarget));

            CompletionException lockEx = assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(lockOnlyTarget, false).join()
            );
            assertInstanceOf(FileAlreadyExistsException.class, lockEx.getCause());
            assertFalse(Files.exists(lockOnlyTarget));

            // 3. Refuse non-existent parent directory cleanly.
            CompletionException missingDirEx = assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(missingDirTarget, false).join()
            );
            assertInstanceOf(IOException.class, missingDirEx.getCause());

            // 4. Create genuinely new database cleanly.
            CatalogSnapshot.OpenResult created =
                    session.createDatabase(freshDb, false).get(10, TimeUnit.SECONDS);
            assertEquals(freshDb.toAbsolutePath().normalize(), created.databasePath());
            assertTrue(created.catalog().databaseOpen());
            assertTrue(created.catalog().tables().isEmpty());
            assertTrue(Files.exists(freshDb));
            assertTrue(Files.exists(tempDir.resolve("fresh_created.db.wal")));

            session.execute("CREATE TABLE created_tbl (id INT NOT NULL);").get(10, TimeUnit.SECONDS);
            assertEquals(1, session.refreshMetadata().get(10, TimeUnit.SECONDS).tables().size());

            // 5. While existingDb is unaffected, active TX protects creating another DB unless rolled back.
            Path secondFresh = tempDir.resolve("second_fresh.db");
            session.execute("BEGIN;").get(10, TimeUnit.SECONDS);
            CompletionException activeTxEx = assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(secondFresh, false).join()
            );
            assertInstanceOf(IllegalStateException.class, activeTxEx.getCause());
            assertFalse(Files.exists(secondFresh));

            // Refusing existing target never closes the currently open database either.
            assertThrows(
                    CompletionException.class,
                    () -> session.createDatabase(existingDb, true).join()
            );
            assertTrue(session.getTransactionStatus().get(10, TimeUnit.SECONDS).active());

            // With rollback=true, switches safely to secondFresh.
            CatalogSnapshot.OpenResult createdSecond =
                    session.createDatabase(secondFresh, true).get(10, TimeUnit.SECONDS);
            assertEquals(secondFresh.toAbsolutePath().normalize(), createdSecond.databasePath());
            assertFalse(createdSecond.catalog().transaction().active());
        }
    }
}
