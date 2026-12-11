package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.catalog.Value;
import com.minidb.common.Utf8Codec;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Typed, non-null B+Tree index key supporting binary serialization and SQL-consistent ordering.
 *
 * <p>{@link DataType#DOUBLE} normalizes {@code -0.0} to {@code +0.0} and rejects {@code NaN} to match
 * Phase 4 SQL expression comparisons. {@link DataType#VARCHAR} compares via {@link String#compareTo(String)}
 * and enforces a {@value #MAX_INDEX_KEY_BYTES}-byte UTF-8 ceiling so at least three worst-case entries
 * always fit inside a 4096-byte page.
 */
public final class IndexKey implements Comparable<IndexKey> {

    public static final int MAX_INDEX_KEY_BYTES = 1024;

    private final DataType type;
    private final Object value;
    private final byte[] utf8Bytes;

    private IndexKey(DataType type, Object value, byte[] utf8Bytes) {
        this.type = Objects.requireNonNull(type, "type must not be null");
        this.value = Objects.requireNonNull(value, "value must not be null");
        this.utf8Bytes = utf8Bytes;
    }

    public static IndexKey of(Value val) {
        Objects.requireNonNull(val, "value must not be null");
        if (val.isNull()) {
            throw new IllegalArgumentException("IndexKey cannot represent NULL");
        }
        return switch (val.getType()) {
            case INT -> new IndexKey(DataType.INT, val.asInt(), null);
            case BIGINT -> new IndexKey(DataType.BIGINT, val.asLong(), null);
            case DOUBLE -> {
                double d = val.asDouble();
                if (Double.isNaN(d)) {
                    throw new IllegalArgumentException("IndexKey cannot represent DOUBLE NaN");
                }
                // Canonicalize -0.0 to +0.0 for exact parity with SQL '=' comparisons.
                if (d == 0.0) {
                    d = 0.0;
                }
                yield new IndexKey(DataType.DOUBLE, d, null);
            }
            case BOOLEAN -> new IndexKey(DataType.BOOLEAN, val.asBoolean(), null);
            case VARCHAR -> {
                String s = val.asString();
                byte[] utf8 = Utf8Codec.encode(s);
                if (utf8.length > MAX_INDEX_KEY_BYTES) {
                    throw new IllegalArgumentException(
                            "VARCHAR key length " + utf8.length
                                    + " exceeds MAX_INDEX_KEY_BYTES (" + MAX_INDEX_KEY_BYTES + ")"
                    );
                }
                yield new IndexKey(DataType.VARCHAR, s, utf8);
            }
        };
    }

    public DataType getType() {
        return type;
    }

    public Value toValue() {
        return switch (type) {
            case INT -> Value.ofInt((Integer) value);
            case BIGINT -> Value.ofBigInt((Long) value);
            case DOUBLE -> Value.ofDouble((Double) value);
            case BOOLEAN -> Value.ofBoolean((Boolean) value);
            case VARCHAR -> Value.ofVarchar((String) value);
        };
    }

    public int encodedLength() {
        return switch (type) {
            case INT -> 4;
            case BIGINT, DOUBLE -> 8;
            case BOOLEAN -> 1;
            case VARCHAR -> 4 + utf8Bytes.length;
        };
    }

    public void writeTo(ByteBuffer buf) {
        switch (type) {
            case INT -> buf.putInt((Integer) value);
            case BIGINT -> buf.putLong((Long) value);
            case DOUBLE -> buf.putDouble((Double) value);
            case BOOLEAN -> buf.put((byte) ((Boolean) value ? 1 : 0));
            case VARCHAR -> {
                buf.putInt(utf8Bytes.length);
                buf.put(utf8Bytes);
            }
        }
    }

    public byte[] encode() {
        ByteBuffer buf = ByteBuffer.allocate(encodedLength()).order(ByteOrder.LITTLE_ENDIAN);
        writeTo(buf);
        return buf.array();
    }

    public static IndexKey decode(ByteBuffer buf, DataType type) {
        Objects.requireNonNull(buf, "buf must not be null");
        Objects.requireNonNull(type, "type must not be null");
        return switch (type) {
            case INT -> {
                requireRemaining(buf, 4);
                yield new IndexKey(DataType.INT, buf.getInt(), null);
            }
            case BIGINT -> {
                requireRemaining(buf, 8);
                yield new IndexKey(DataType.BIGINT, buf.getLong(), null);
            }
            case DOUBLE -> {
                requireRemaining(buf, 8);
                double d = buf.getDouble();
                if (Double.isNaN(d)) {
                    throw new IllegalStateException("Corrupted B+Tree key: NaN DOUBLE found");
                }
                if (d == 0.0) {
                    d = 0.0;
                }
                yield new IndexKey(DataType.DOUBLE, d, null);
            }
            case BOOLEAN -> {
                requireRemaining(buf, 1);
                byte b = buf.get();
                if (b != 0 && b != 1) {
                    throw new IllegalStateException("Corrupted B+Tree key: invalid BOOLEAN byte " + b);
                }
                yield new IndexKey(DataType.BOOLEAN, b == 1, null);
            }
            case VARCHAR -> {
                requireRemaining(buf, 4);
                int len = buf.getInt();
                if (len < 0 || len > MAX_INDEX_KEY_BYTES || len > buf.remaining()) {
                    throw new IllegalStateException("Corrupted B+Tree VARCHAR key length " + len);
                }
                byte[] bytes = new byte[len];
                buf.get(bytes);
                String decoded = Utf8Codec.decode(bytes);
                yield new IndexKey(DataType.VARCHAR, decoded, bytes);
            }
        };
    }

    private static void requireRemaining(ByteBuffer buf, int needed) {
        if (buf.remaining() < needed) {
            throw new IllegalStateException(
                    "Corrupted B+Tree key: needed " + needed + " bytes, remaining " + buf.remaining()
            );
        }
    }

    @Override
    public int compareTo(IndexKey other) {
        Objects.requireNonNull(other, "other must not be null");
        if (this.type != other.type) {
            throw new IllegalArgumentException("Cannot compare IndexKeys of types " + this.type + " and " + other.type);
        }
        return switch (type) {
            case INT -> Integer.compare((Integer) value, (Integer) other.value);
            case BIGINT -> Long.compare((Long) value, (Long) other.value);
            case DOUBLE -> Double.compare((Double) value, (Double) other.value);
            case BOOLEAN -> Boolean.compare((Boolean) value, (Boolean) other.value);
            case VARCHAR -> ((String) value).compareTo((String) other.value);
        };
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof IndexKey other) || this.type != other.type) {
            return false;
        }
        return this.value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, value);
    }

    @Override
    public String toString() {
        return String.valueOf(value);
    }
}
