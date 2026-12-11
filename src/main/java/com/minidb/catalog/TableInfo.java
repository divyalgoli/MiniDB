package com.minidb.catalog;

import java.util.Objects;

/**
 * Runtime descriptor returned by {@link Catalog}, pairing persisted {@link TableMetadata}
 * with its live {@link TableHeap}.
 *
 * @param metadata  persisted table metadata
 * @param tableHeap live table heap backed by the buffer pool
 */
public record TableInfo(TableMetadata metadata, TableHeap tableHeap) {

    public TableInfo {
        Objects.requireNonNull(metadata, "metadata must not be null");
        Objects.requireNonNull(tableHeap, "tableHeap must not be null");
    }

    public int tableId() {
        return metadata.tableId();
    }

    public String name() {
        return metadata.tableName();
    }

    public Schema schema() {
        return metadata.schema();
    }

    public int firstPageId() {
        return metadata.firstPageId();
    }
}
