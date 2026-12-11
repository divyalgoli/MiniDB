package com.minidb.catalog;

import com.minidb.common.Utf8Codec;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Immutable row of typed {@link Value}s validated against its {@link Schema}, supporting
 * little-endian binary serialization with a leading null bitmap.
 */
public final class Tuple {

    private final Schema schema;
    private final List<Value> values;

    /**
     * Constructs and validates a tuple against {@code schema}.
     *
     * @param schema schema governing column count, types, lengths, and nullability
     * @param values field values in schema column order
     */
    public Tuple(Schema schema, List<Value> values) {
        this.schema = Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(values, "values must not be null");
        if (values.size() != schema.getColumnCount()) {
            throw new IllegalArgumentException(
                    "Tuple value count " + values.size() + " does not match schema column count "
                            + schema.getColumnCount()
            );
        }

        for (int i = 0; i < values.size(); i++) {
            Column col = schema.getColumn(i);
            Value val = values.get(i);
            if (val == null) {
                throw new IllegalArgumentException("Value at index " + i + " must not be Java null; use Value.ofNull");
            }
            if (val.getType() != col.type()) {
                throw new IllegalArgumentException(
                        "Type mismatch at column '" + col.name() + "': expected "
                                + col.type() + ", got " + val.getType()
                );
            }
            if (val.isNull()) {
                if (!col.nullable()) {
                    throw new IllegalArgumentException(
                            "Column '" + col.name() + "' is NOT NULL"
                    );
                }
            } else if (col.type() == DataType.VARCHAR) {
                byte[] encoded = Utf8Codec.encode(val.asString());
                if (encoded.length > col.maxLength()) {
                    throw new IllegalArgumentException(
                            "VARCHAR value for column '" + col.name() + "' exceeds maxLength "
                                    + col.maxLength() + " bytes (got " + encoded.length + ")"
                    );
                }
            }
        }
        this.values = List.copyOf(values);
    }

    public static Tuple of(Schema schema, Value... values) {
        Objects.requireNonNull(values, "values must not be null");
        return new Tuple(schema, Arrays.asList(values));
    }

    public Schema getSchema() {
        return schema;
    }

    public List<Value> getValues() {
        return values;
    }

    public Value getValue(int columnIndex) {
        return values.get(columnIndex);
    }

    public Value getValue(String columnName) {
        return values.get(schema.getColumnIndex(columnName));
    }

    /**
     * Serializes this tuple using its {@link Schema} in little-endian binary format:
     * {@code [null bitmap: ceil(N / 8) bytes][non-null field payloads in column order]}.
     */
    public byte[] serialize() {
        int colCount = schema.getColumnCount();
        int bitmapBytes = (colCount + 7) / 8;
        byte[] bitmap = new byte[bitmapBytes];
        byte[][] varcharPayloads = new byte[colCount][];
        int payloadBytes = 0;

        for (int i = 0; i < colCount; i++) {
            Value val = values.get(i);
            if (val.isNull()) {
                bitmap[i / 8] |= (byte) (1 << (i % 8));
                continue;
            }
            switch (val.getType()) {
                case INT -> payloadBytes += 4;
                case BIGINT, DOUBLE -> payloadBytes += 8;
                case BOOLEAN -> payloadBytes += 1;
                case VARCHAR -> {
                    byte[] utf8 = Utf8Codec.encode(val.asString());
                    varcharPayloads[i] = utf8;
                    payloadBytes += 4 + utf8.length;
                }
            }
        }

        ByteBuffer buf = ByteBuffer.allocate(bitmapBytes + payloadBytes).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(bitmap);

        for (int i = 0; i < colCount; i++) {
            Value val = values.get(i);
            if (val.isNull()) {
                continue;
            }
            switch (val.getType()) {
                case INT -> buf.putInt(val.asInt());
                case BIGINT -> buf.putLong(val.asLong());
                case DOUBLE -> buf.putDouble(val.asDouble());
                case BOOLEAN -> buf.put((byte) (val.asBoolean() ? 1 : 0));
                case VARCHAR -> {
                    byte[] utf8 = varcharPayloads[i];
                    buf.putInt(utf8.length);
                    buf.put(utf8);
                }
            }
        }
        return buf.array();
    }

    /**
     * Deserializes a {@link Tuple} from binary bytes against {@code schema}, validating bitmap
     * padding, nullability, boolean encodings, strict UTF-8, and exact length consumption.
     */
    public static Tuple deserialize(byte[] bytes, Schema schema) {
        Objects.requireNonNull(schema, "schema must not be null");
        if (bytes == null) {
            throw new IllegalStateException("Corrupted tuple bytes: buffer is null");
        }

        int colCount = schema.getColumnCount();
        int bitmapBytes = (colCount + 7) / 8;
        if (bytes.length < bitmapBytes) {
            throw new IllegalStateException(
                    "Corrupted tuple bytes: length " + bytes.length + " < bitmap size " + bitmapBytes
            );
        }

        ByteBuffer buf = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byte[] bitmap = new byte[bitmapBytes];
        buf.get(bitmap);

        int remainderBits = colCount % 8;
        if (remainderBits != 0) {
            int unusedMask = (~((1 << remainderBits) - 1)) & 0xFF;
            if ((bitmap[bitmapBytes - 1] & unusedMask) != 0) {
                throw new IllegalStateException("Corrupted tuple bytes: non-zero padding bits in null bitmap");
            }
        }

        Value[] decoded = new Value[colCount];
        for (int i = 0; i < colCount; i++) {
            Column col = schema.getColumn(i);
            boolean isNull = (bitmap[i / 8] & (1 << (i % 8))) != 0;
            if (isNull) {
                if (!col.nullable()) {
                    throw new IllegalStateException(
                            "Corrupted tuple bytes: NULL value in NOT NULL column '" + col.name() + "'"
                    );
                }
                decoded[i] = Value.ofNull(col.type());
                continue;
            }

            decoded[i] = switch (col.type()) {
                case INT -> {
                    requireRemaining(buf, 4, col.name());
                    yield Value.ofInt(buf.getInt());
                }
                case BIGINT -> {
                    requireRemaining(buf, 8, col.name());
                    yield Value.ofBigInt(buf.getLong());
                }
                case DOUBLE -> {
                    requireRemaining(buf, 8, col.name());
                    yield Value.ofDouble(buf.getDouble());
                }
                case BOOLEAN -> {
                    requireRemaining(buf, 1, col.name());
                    byte b = buf.get();
                    if (b != 0 && b != 1) {
                        throw new IllegalStateException(
                                "Corrupted tuple bytes: invalid BOOLEAN byte " + b + " in column '" + col.name() + "'"
                        );
                    }
                    yield Value.ofBoolean(b == 1);
                }
                case VARCHAR -> {
                    requireRemaining(buf, 4, col.name());
                    int len = buf.getInt();
                    if (len < 0 || len > col.maxLength() || len > buf.remaining()) {
                        throw new IllegalStateException(
                                "Corrupted tuple bytes: invalid VARCHAR length " + len
                                        + " for column '" + col.name() + "'"
                        );
                    }
                    byte[] utf8 = new byte[len];
                    buf.get(utf8);
                    yield Value.ofVarchar(Utf8Codec.decode(utf8));
                }
            };
        }

        if (buf.hasRemaining()) {
            throw new IllegalStateException(
                    "Corrupted tuple bytes: unexpected trailing bytes=" + buf.remaining()
            );
        }

        return new Tuple(schema, List.of(decoded));
    }

    private static void requireRemaining(ByteBuffer buf, int needed, String colName) {
        if (buf.remaining() < needed) {
            throw new IllegalStateException(
                    "Corrupted tuple bytes: truncated field '" + colName
                            + "' (needed " + needed + ", remaining " + buf.remaining() + ")"
            );
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Tuple other)) {
            return false;
        }
        return this.schema.equals(other.schema) && this.values.equals(other.values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schema, values);
    }
}
