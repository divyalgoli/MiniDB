package com.minidb.catalog;

import com.minidb.common.Utf8Codec;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable ordered collection of {@link Column} definitions with binary serialization
 * and O(1) case-insensitive column lookup.
 */
public final class Schema {

    private static final int MIN_SERIALIZED_COLUMN_BYTES = 11;

    private final List<Column> columns;
    private final Map<String, Integer> nameToIndex;

    /**
     * Creates a schema from one or more columns with unique case-insensitive names.
     *
     * @param columns ordered non-empty list of columns
     */
    public Schema(List<Column> columns) {
        Objects.requireNonNull(columns, "columns must not be null");
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("Schema must contain at least one column");
        }
        for (Column col : columns) {
            if (col == null) {
                throw new IllegalArgumentException("Schema must not contain null columns");
            }
        }
        this.columns = List.copyOf(columns);
        Map<String, Integer> indexMap = new HashMap<>(this.columns.size() * 2);
        for (int i = 0; i < this.columns.size(); i++) {
            String normalized = normalize(this.columns.get(i).name());
            if (indexMap.put(normalized, i) != null) {
                throw new IllegalArgumentException("Duplicate column name: " + this.columns.get(i).name());
            }
        }
        this.nameToIndex = Map.copyOf(indexMap);
    }

    public List<Column> getColumns() {
        return columns;
    }

    public int getColumnCount() {
        return columns.size();
    }

    public Column getColumn(int index) {
        return columns.get(index);
    }

    public Column getColumn(String name) {
        return columns.get(getColumnIndex(name));
    }

    public int getColumnIndex(String name) {
        if (name == null) {
            throw new IllegalArgumentException("Column name must not be null");
        }
        Integer idx = nameToIndex.get(normalize(name));
        if (idx == null) {
            throw new IllegalArgumentException("Unknown column: " + name);
        }
        return idx;
    }

    public boolean hasColumn(String name) {
        return name != null && nameToIndex.containsKey(normalize(name));
    }

    /**
     * Serializes this schema using little-endian binary encoding and permanent {@link DataType} codes.
     */
    public byte[] toBytes() {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream ignored = new DataOutputStream(baos)) {
            int totalBytes = 4;
            byte[][] encodedNames = new byte[columns.size()][];
            for (int i = 0; i < columns.size(); i++) {
                encodedNames[i] = Utf8Codec.encode(columns.get(i).name());
                totalBytes += 4 + encodedNames[i].length + 1 + 4 + 1;
            }
            ByteBuffer buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN);
            buf.putInt(columns.size());
            for (int i = 0; i < columns.size(); i++) {
                Column col = columns.get(i);
                buf.putInt(encodedNames[i].length);
                buf.put(encodedNames[i]);
                buf.put(col.type().getCode());
                buf.putInt(col.maxLength());
                buf.put((byte) (col.nullable() ? 1 : 0));
            }
            return buf.array();
        } catch (IOException ex) {
            throw new IllegalStateException("Unexpected error serializing schema", ex);
        }
    }

    /**
     * Deserializes a {@link Schema} from binary bytes, rejecting corrupt headers, type codes,
     * malformed UTF-8 names, or trailing bytes.
     */
    public static Schema fromBytes(byte[] bytes) {
        if (bytes == null || bytes.length < 4) {
            throw new IllegalStateException("Corrupted schema bytes: buffer too short");
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        int columnCount = buf.getInt();
        if (columnCount <= 0 || columnCount > buf.remaining() / MIN_SERIALIZED_COLUMN_BYTES) {
            throw new IllegalStateException("Corrupted schema bytes: invalid columnCount=" + columnCount);
        }

        Column[] cols = new Column[columnCount];
        for (int i = 0; i < columnCount; i++) {
            if (buf.remaining() < 4) {
                throw new IllegalStateException("Corrupted schema bytes: truncated column header");
            }
            int nameLen = buf.getInt();
            if (nameLen <= 0 || nameLen > buf.remaining()) {
                throw new IllegalStateException("Corrupted schema bytes: invalid column nameLen=" + nameLen);
            }
            byte[] nameBytes = new byte[nameLen];
            buf.get(nameBytes);
            String colName = Utf8Codec.decode(nameBytes);

            if (buf.remaining() < 6) {
                throw new IllegalStateException("Corrupted schema bytes: truncated column metadata");
            }
            byte typeCode = buf.get();
            DataType type;
            try {
                type = DataType.fromCode(typeCode);
            } catch (IllegalArgumentException ex) {
                throw new IllegalStateException("Corrupted schema bytes: " + ex.getMessage(), ex);
            }

            int maxLength = buf.getInt();
            byte nullableByte = buf.get();
            if (nullableByte != 0 && nullableByte != 1) {
                throw new IllegalStateException("Corrupted schema bytes: invalid nullable flag=" + nullableByte);
            }
            try {
                cols[i] = new Column(colName, type, maxLength, nullableByte == 1);
            } catch (IllegalArgumentException ex) {
                throw new IllegalStateException("Corrupted schema column definition", ex);
            }
        }

        if (buf.hasRemaining()) {
            throw new IllegalStateException("Corrupted schema bytes: unexpected trailing bytes=" + buf.remaining());
        }
        try {
            return new Schema(List.of(cols));
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("Corrupted schema: " + ex.getMessage(), ex);
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Schema other)) {
            return false;
        }
        return this.columns.equals(other.columns);
    }

    @Override
    public int hashCode() {
        return columns.hashCode();
    }

    private static String normalize(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
