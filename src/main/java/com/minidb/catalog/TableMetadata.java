package com.minidb.catalog;

import com.minidb.common.Utf8Codec;
import java.util.Base64;
import java.util.Objects;

/**
 * Persistent metadata descriptor for a database table stored inside the system catalog.
 *
 * @param tableId     unique positive table identifier ({@code >= 1})
 * @param tableName   non-blank table name (at most {@value #MAX_TABLE_NAME_BYTES} UTF-8 bytes)
 * @param schema      table column schema
 * @param firstPageId starting page ID of the table's {@link TableHeap} ({@code >= 1})
 */
public record TableMetadata(int tableId, String tableName, Schema schema, int firstPageId) {

    public static final int MAX_TABLE_NAME_BYTES = 128;
    public static final int MAX_SCHEMA_B64_BYTES = 3927;

    public TableMetadata {
        if (tableId < 1) {
            throw new IllegalArgumentException("tableId must be >= 1, got " + tableId);
        }
        if (tableName == null || tableName.isBlank()) {
            throw new IllegalArgumentException("tableName must not be null or blank");
        }
        byte[] nameBytes = Utf8Codec.encode(tableName);
        if (nameBytes.length > MAX_TABLE_NAME_BYTES) {
            throw new IllegalArgumentException(
                    "tableName exceeds " + MAX_TABLE_NAME_BYTES + " UTF-8 bytes (got " + nameBytes.length + ")"
            );
        }
        Objects.requireNonNull(schema, "schema must not be null");
        String encodedSchema = Base64.getEncoder().encodeToString(schema.toBytes());
        if (encodedSchema.length() > MAX_SCHEMA_B64_BYTES) {
            throw new IllegalArgumentException(
                    "Serialized schema exceeds " + MAX_SCHEMA_B64_BYTES
                            + " Base64 bytes (got " + encodedSchema.length() + ")"
            );
        }
        if (firstPageId < 1) {
            throw new IllegalArgumentException("firstPageId must be >= 1 (page 0 is reserved), got " + firstPageId);
        }
    }

    Tuple toCatalogTuple(Schema catalogSchema) {
        String schemaB64 = Base64.getEncoder().encodeToString(schema.toBytes());
        return Tuple.of(
                catalogSchema,
                Value.ofInt(tableId),
                Value.ofVarchar(tableName),
                Value.ofInt(firstPageId),
                Value.ofVarchar(schemaB64)
        );
    }

    static TableMetadata fromCatalogTuple(Tuple tuple) {
        Objects.requireNonNull(tuple, "tuple must not be null");
        try {
            int id = tuple.getValue(0).asInt();
            String name = tuple.getValue(1).asString();
            int firstPage = tuple.getValue(2).asInt();
            String schemaB64 = tuple.getValue(3).asString();
            byte[] schemaBytes = Base64.getDecoder().decode(schemaB64);
            Schema decodedSchema = Schema.fromBytes(schemaBytes);
            return new TableMetadata(id, name, decodedSchema, firstPage);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("Corrupted catalog metadata record", ex);
        }
    }
}
