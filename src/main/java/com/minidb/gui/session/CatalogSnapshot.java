package com.minidb.gui.session;

import com.minidb.catalog.DataType;
import com.minidb.tx.RecoveryResult;
import com.minidb.tx.TransactionState;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * Immutable catalog, schema, index, and transaction metadata snapshots for GUI presentation.
 */
public record CatalogSnapshot(
        boolean databaseOpen,
        Path databasePath,
        List<TableSnapshot> tables,
        TransactionStatusSnapshot transaction,
        boolean catalogUnusable
) {

    public CatalogSnapshot {
        tables = List.copyOf(tables);
        Objects.requireNonNull(transaction, "transaction must not be null");
    }

    public static CatalogSnapshot closed() {
        return new CatalogSnapshot(false, null, List.of(), TransactionStatusSnapshot.NONE, false);
    }

    public record ColumnSnapshot(String name, DataType type, int maxLength, boolean nullable) {
        public ColumnSnapshot {
            Objects.requireNonNull(name, "name must not be null");
            Objects.requireNonNull(type, "type must not be null");
        }
    }

    public record IndexSnapshot(
            String name,
            int columnIndex,
            String columnName,
            DataType keyType,
            int rootPageId,
            boolean usable
    ) {
        public IndexSnapshot {
            Objects.requireNonNull(name, "name must not be null");
            Objects.requireNonNull(columnName, "columnName must not be null");
            Objects.requireNonNull(keyType, "keyType must not be null");
        }
    }

    public record TableSnapshot(
            int tableId,
            String name,
            List<ColumnSnapshot> columns,
            List<IndexSnapshot> indexes,
            boolean indexesConsistent
    ) {
        public TableSnapshot {
            Objects.requireNonNull(name, "name must not be null");
            columns = List.copyOf(columns);
            indexes = List.copyOf(indexes);
        }
    }

    public record TransactionStatusSnapshot(
            boolean active,
            long transactionId,
            TransactionState state,
            boolean explicit,
            boolean failStop
    ) {
        public static final TransactionStatusSnapshot NONE =
                new TransactionStatusSnapshot(false, -1L, null, false, false);
    }

    public record OpenResult(
            Path databasePath,
            RecoveryResult recovery,
            CatalogSnapshot catalog
    ) {
        public OpenResult {
            Objects.requireNonNull(databasePath, "databasePath must not be null");
            Objects.requireNonNull(catalog, "catalog must not be null");
        }
    }
}
