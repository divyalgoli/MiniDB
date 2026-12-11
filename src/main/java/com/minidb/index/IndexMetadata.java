package com.minidb.index;

import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.Utf8Codec;

import java.util.List;
import java.util.Objects;

/**
 * Persistent descriptor for a B+Tree index stored inside the internal index catalog heap.
 */
public record IndexMetadata(
        int indexId,
        String indexName,
        int tableId,
        int columnIndex,
        DataType keyType,
        int rootPageId
) {

    public static final int MAX_INDEX_NAME_BYTES = 128;

    public static final Schema INDEX_CATALOG_SCHEMA = new Schema(List.of(
            Column.notNull("index_id", DataType.INT),
            Column.varchar("index_name", MAX_INDEX_NAME_BYTES, false),
            Column.notNull("table_id", DataType.INT),
            Column.notNull("column_index", DataType.INT),
            Column.notNull("key_type_code", DataType.INT),
            Column.notNull("root_page_id", DataType.INT)
    ));

    public IndexMetadata {
        if (indexId < 1) {
            throw new IllegalArgumentException("indexId must be >= 1, got " + indexId);
        }
        if (indexName == null || indexName.isBlank()) {
            throw new IllegalArgumentException("indexName must not be null or blank");
        }
        byte[] nameBytes = Utf8Codec.encode(indexName);
        if (nameBytes.length > MAX_INDEX_NAME_BYTES) {
            throw new IllegalArgumentException(
                    "indexName exceeds " + MAX_INDEX_NAME_BYTES + " UTF-8 bytes"
            );
        }
        if (tableId < 1) {
            throw new IllegalArgumentException("tableId must be >= 1, got " + tableId);
        }
        if (columnIndex < 0) {
            throw new IllegalArgumentException("columnIndex must be >= 0, got " + columnIndex);
        }
        Objects.requireNonNull(keyType, "keyType must not be null");
        if (rootPageId < 1) {
            throw new IllegalArgumentException("rootPageId must be >= 1, got " + rootPageId);
        }
    }

    public IndexMetadata withRootPageId(int newRootPageId) {
        return new IndexMetadata(indexId, indexName, tableId, columnIndex, keyType, newRootPageId);
    }

    public Tuple toCatalogTuple() {
        return Tuple.of(
                INDEX_CATALOG_SCHEMA,
                Value.ofInt(indexId),
                Value.ofVarchar(indexName),
                Value.ofInt(tableId),
                Value.ofInt(columnIndex),
                Value.ofInt(keyType.getCode()),
                Value.ofInt(rootPageId)
        );
    }

    public static IndexMetadata fromCatalogTuple(Tuple tuple) {
        Objects.requireNonNull(tuple, "tuple must not be null");
        try {
            int id = tuple.getValue(0).asInt();
            String name = tuple.getValue(1).asString();
            int tblId = tuple.getValue(2).asInt();
            int colIdx = tuple.getValue(3).asInt();
            int typeCode = tuple.getValue(4).asInt();
            if (typeCode < Byte.MIN_VALUE || typeCode > Byte.MAX_VALUE) {
                throw new IllegalArgumentException("Invalid DataType code: " + typeCode);
            }
            DataType keyType = DataType.fromCode((byte) typeCode);
            int rootId = tuple.getValue(5).asInt();
            return new IndexMetadata(id, name, tblId, colIdx, keyType, rootId);
        } catch (IllegalArgumentException | IllegalStateException ex) {
            throw new IllegalStateException("Corrupted index catalog metadata record", ex);
        }
    }
}
