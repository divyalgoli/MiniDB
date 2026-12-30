package com.minidb.gui.ui;

import com.minidb.catalog.DataType;
import com.minidb.execution.ExecutionException;
import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.planner.PlanningException;
import com.minidb.sql.SqlParseException;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.tx.DeadlockException;
import com.minidb.tx.LogSequenceNumber;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.TransactionException;
import com.minidb.tx.TransactionState;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StudioFormatTest {

    @Test
    void formatsColumnDataTypesNullabilityAndNumericAlignment() {
        assertEquals("INT", StudioFormat.formatDataType(
                new CatalogSnapshot.ColumnSnapshot("id", DataType.INT, 4, false)));
        assertEquals("BIGINT", StudioFormat.formatDataType(
                new CatalogSnapshot.ColumnSnapshot("big_id", DataType.BIGINT, 8, true)));
        assertEquals("DOUBLE", StudioFormat.formatDataType(
                new CatalogSnapshot.ColumnSnapshot("score", DataType.DOUBLE, 8, true)));
        assertEquals("BOOLEAN", StudioFormat.formatDataType(
                new CatalogSnapshot.ColumnSnapshot("active", DataType.BOOLEAN, 1, false)));
        assertEquals("VARCHAR(64)", StudioFormat.formatDataType(
                new CatalogSnapshot.ColumnSnapshot("email", DataType.VARCHAR, 64, false)));

        assertTrue(StudioFormat.isNumericType(DataType.INT));
        assertTrue(StudioFormat.isNumericType(DataType.BIGINT));
        assertTrue(StudioFormat.isNumericType(DataType.DOUBLE));
        assertFalse(StudioFormat.isNumericType(DataType.BOOLEAN));
        assertFalse(StudioFormat.isNumericType(DataType.VARCHAR));

        assertEquals("NOT NULL", StudioFormat.formatNullability(false));
        assertEquals("NULL", StudioFormat.formatNullability(true));
    }

    @Test
    void formatsTransactionBadgesAndOpenStatus() {
        assertEquals("TX: None", StudioFormat.formatTransactionBadge(CatalogSnapshot.TransactionStatusSnapshot.NONE));
        assertEquals("TX #7 ACTIVE (explicit)", StudioFormat.formatTransactionBadge(
                new CatalogSnapshot.TransactionStatusSnapshot(true, 7L, TransactionState.ACTIVE, true, false)));
        assertEquals("TX #9 FAIL-STOP", StudioFormat.formatTransactionBadge(
                new CatalogSnapshot.TransactionStatusSnapshot(true, 9L, TransactionState.IN_DOUBT, true, true)));
        assertEquals("TX: FAIL-STOP", StudioFormat.formatTransactionBadge(
                new CatalogSnapshot.TransactionStatusSnapshot(false, -1L, null, false, true)));

        Path dbPath = Path.of("sample.db").toAbsolutePath().normalize();
        long firstLsn = LogSequenceNumber.INITIAL_LSN;
        RecoveryResult cleanWal = new RecoveryResult(firstLsn, firstLsn + 48, firstLsn, 1L, 2L, 3, 1, 0, 0, 0, 0);
        CatalogSnapshot snap = new CatalogSnapshot(true, dbPath, List.of(), CatalogSnapshot.TransactionStatusSnapshot.NONE, false);
        assertEquals(
                "Opened sample.db (0 tables) — WAL clean (3 records)",
                StudioFormat.formatOpenStatus(new CatalogSnapshot.OpenResult(dbPath, cleanWal, snap))
        );

        RecoveryResult recoveredWal = new RecoveryResult(firstLsn, firstLsn + 96, firstLsn, 2L, 3L, 5, 1, 1, 2, 1, 1);
        assertEquals(
                "Opened sample.db (0 tables) — WAL recovered (redo=2, undo=1)",
                StudioFormat.formatOpenStatus(new CatalogSnapshot.OpenResult(dbPath, recoveredWal, snap))
        );
    }

    @Test
    void resolvesSelectedSqlAndCategorizesErrorsConsistentlyWithCli() {
        assertEquals("SELECT 1;\nSELECT 2;", StudioFormat.resolveSqlToExecute("SELECT 1;\nSELECT 2;", ""));
        assertEquals("SELECT 1;", StudioFormat.resolveSqlToExecute("SELECT 1;", "   "));
        assertEquals("SELECT 2;", StudioFormat.resolveSqlToExecute("SELECT 1;\nSELECT 2;", "SELECT 2;"));

        assertEquals("Syntax Error: bad token at line 1, column 1",
                StudioFormat.categorizeError(new SqlParseException("bad token", 1, 1)).formattedLine());
        assertEquals("Semantic Error: unknown column",
                StudioFormat.categorizeError(new PlanningException("unknown column")).formattedLine());
        assertEquals("Execution Error: null not allowed",
                StudioFormat.categorizeError(new ExecutionException("null not allowed")).formattedLine());
        assertEquals("Transaction Error: conflict",
                StudioFormat.categorizeError(new TransactionException("conflict")).formattedLine());

        StudioFormat.CategorizedError deadlock = StudioFormat.categorizeError(
                new CompletionException(new DeadlockException("victim aborted")));
        assertEquals("Transaction", deadlock.category());
        assertEquals("Hint: the transaction was aborted; start again with BEGIN;", deadlock.hint());

        assertEquals("Resource", StudioFormat.categorizeError(new BufferPoolFullException("full")).category());
        assertEquals("Storage", StudioFormat.categorizeError(new IOException("disk")).category());
        assertEquals("Storage", StudioFormat.categorizeError(new UncheckedIOException(new IOException("disk"))).category());
        assertEquals("Request", StudioFormat.categorizeError(new IllegalArgumentException("arg")).category());
        assertEquals("State", StudioFormat.categorizeError(new IllegalStateException("closed")).category());

        assertNull(StudioFormat.categorizeError(new ExecutionException("x")).hint());
        assertTrue(StudioFormat.formatDuration(500_000L).endsWith("ms"));
        assertTrue(StudioFormat.formatDuration(1_500_000_000L).endsWith("s"));

        assertEquals("SELECT id, name FROM users;",
                StudioFormat.formatHistoryPreview("  SELECT  id,\n  name\n  FROM users;  "));
        String longSql = "SELECT " + "a".repeat(200) + ";";
        String preview = StudioFormat.formatHistoryPreview(longSql);
        assertEquals(140, preview.length());
        assertTrue(preview.endsWith("..."));
    }
}
