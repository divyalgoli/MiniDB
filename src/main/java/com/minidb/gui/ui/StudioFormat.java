package com.minidb.gui.ui;

import com.minidb.catalog.DataType;
import com.minidb.execution.ExecutionException;
import com.minidb.gui.session.CatalogSnapshot;
import com.minidb.planner.PlanningException;
import com.minidb.sql.SqlParseException;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.tx.DeadlockException;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.TransactionException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.CompletionException;

/**
 * Shared display, error categorization, and SQL selection formatting helpers for MiniDB Studio.
 */
final class StudioFormat {

    record CategorizedError(String category, String message, String hint) {
        String formattedLine() {
            return category + " Error: " + message;
        }
    }

    private StudioFormat() {
    }

    static String formatDataType(CatalogSnapshot.ColumnSnapshot column) {
        if (column.type() == DataType.VARCHAR) {
            return "VARCHAR(" + column.maxLength() + ")";
        }
        return column.type().name();
    }

    static boolean isNumericType(DataType type) {
        return type == DataType.INT || type == DataType.BIGINT || type == DataType.DOUBLE;
    }

    static String formatNullability(boolean nullable) {
        return nullable ? "NULL" : "NOT NULL";
    }

    static String formatDatabaseName(Path dbPath) {
        if (dbPath == null) {
            return "Database";
        }
        Path fileName = dbPath.getFileName();
        return fileName != null ? fileName.toString() : dbPath.toString();
    }

    static String formatTransactionBadge(CatalogSnapshot.TransactionStatusSnapshot tx) {
        if (tx == null) {
            return "TX: None";
        }
        if (tx.failStop()) {
            return tx.active()
                    ? "TX #" + tx.transactionId() + " FAIL-STOP"
                    : "TX: FAIL-STOP";
        }
        if (!tx.active()) {
            return "TX: None";
        }
        String mode = tx.explicit() ? "explicit" : "auto";
        String state = tx.state() != null ? tx.state().name() : "ACTIVE";
        return "TX #" + tx.transactionId() + " " + state + " (" + mode + ")";
    }

    static String formatOpenStatus(CatalogSnapshot.OpenResult openResult) {
        String name = formatDatabaseName(openResult.databasePath());
        int tableCount = openResult.catalog().tables().size();
        String tableSummary = tableCount == 1 ? "1 table" : tableCount + " tables";
        RecoveryResult recovery = openResult.recovery();
        if (recovery == null || recovery.totalRecordsScanned() == 0) {
            return "Opened " + name + " (" + tableSummary + ")";
        }
        if (recovery.redoneRecords() == 0 && recovery.undoneRecords() == 0) {
            return "Opened " + name + " (" + tableSummary + ") — WAL clean ("
                    + recovery.totalRecordsScanned() + " records)";
        }
        return "Opened " + name + " (" + tableSummary + ") — WAL recovered (redo="
                + recovery.redoneRecords() + ", undo=" + recovery.undoneRecords() + ")";
    }

    static String formatDuration(long nanos) {
        long clamped = Math.max(0L, nanos);
        if (clamped < 1_000_000L) {
            return String.format(Locale.ROOT, "%.2f ms", clamped / 1_000_000.0);
        }
        if (clamped < 1_000_000_000L) {
            return String.format(Locale.ROOT, "%.1f ms", clamped / 1_000_000.0);
        }
        return String.format(Locale.ROOT, "%.2f s", clamped / 1_000_000_000.0);
    }

    /**
     * Resolves single-statement SQL to run: uses {@code selectedText} when non-blank, otherwise
     * falls back to the complete {@code editorText}.
     */
    static String resolveSqlToExecute(String editorText, String selectedText) {
        if (selectedText != null && !selectedText.isBlank()) {
            return selectedText;
        }
        return editorText != null ? editorText : "";
    }

    /**
     * Produces a compact single-line preview of submitted SQL for Query History list cells.
     */
    static String formatHistoryPreview(String sql) {
        if (sql == null || sql.isBlank()) {
            return "";
        }
        String collapsed = sql.replaceAll("\\s+", " ").strip();
        int maxLen = 140;
        if (collapsed.length() <= maxLen) {
            return collapsed;
        }
        return collapsed.substring(0, maxLen - 3) + "...";
    }

    /**
     * Categorizes execution failures consistently with {@link com.minidb.cli.Repl}.
     */
    static CategorizedError categorizeError(Throwable throwable) {
        Throwable root = unwrap(throwable);
        String category = switch (root) {
            case SqlParseException ignored -> "Syntax";
            case PlanningException ignored -> "Semantic";
            case ExecutionException ignored -> "Execution";
            case TransactionException ignored -> "Transaction";
            case BufferPoolFullException ignored -> "Resource";
            case IOException ignored -> "Storage";
            case UncheckedIOException ignored -> "Storage";
            case IllegalArgumentException ignored -> "Request";
            default -> "State";
        };
        String message = (root != null && root.getMessage() != null && !root.getMessage().isBlank())
                ? root.getMessage()
                : (root != null ? root.getClass().getSimpleName() : "Unknown error");
        String hint = root instanceof DeadlockException
                ? "Hint: the transaction was aborted; start again with BEGIN;"
                : null;
        return new CategorizedError(category, message, hint);
    }

    static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException
                || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
