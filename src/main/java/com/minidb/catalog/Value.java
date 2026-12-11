package com.minidb.catalog;

import com.minidb.common.Utf8Codec;
import java.util.Objects;

/**
 * Immutable typed field value supporting SQL {@code NULL} while preserving its {@link DataType}.
 *
 * <p>{@link DataType#DOUBLE} uses total IEEE-754 ordering consistent with {@link Double#compare(double, double)}:
 * {@code -Infinity < finite negatives < -0.0 < +0.0 < finite positives < +Infinity < NaN}.
 * {@code equals} and {@code hashCode} align with {@code Double.compare} and {@link Double#hashCode(double)}.
 */
public final class Value implements Comparable<Value> {

    private final DataType type;
    private final Object raw;

    private Value(DataType type, Object raw) {
        this.type = Objects.requireNonNull(type, "type must not be null");
        this.raw = raw;
    }

    public static Value ofInt(int value) {
        return new Value(DataType.INT, value);
    }

    public static Value ofBigInt(long value) {
        return new Value(DataType.BIGINT, value);
    }

    public static Value ofDouble(double value) {
        return new Value(DataType.DOUBLE, value);
    }

    public static Value ofBoolean(boolean value) {
        return new Value(DataType.BOOLEAN, value);
    }

    public static Value ofVarchar(String value) {
        Objects.requireNonNull(value, "VARCHAR value must not be null; use ofNull(DataType.VARCHAR)");
        // Validate UTF-8 encodability eagerly so invalid surrogate strings fail immediately.
        Utf8Codec.encode(value);
        return new Value(DataType.VARCHAR, value);
    }

    public static Value ofNull(DataType type) {
        return new Value(type, null);
    }

    public DataType getType() {
        return type;
    }

    public boolean isNull() {
        return raw == null;
    }

    public int asInt() {
        requireNonNullType(DataType.INT);
        return (Integer) raw;
    }

    public long asLong() {
        requireNonNullType(DataType.BIGINT);
        return (Long) raw;
    }

    public double asDouble() {
        requireNonNullType(DataType.DOUBLE);
        return (Double) raw;
    }

    public boolean asBoolean() {
        requireNonNullType(DataType.BOOLEAN);
        return (Boolean) raw;
    }

    public String asString() {
        requireNonNullType(DataType.VARCHAR);
        return (String) raw;
    }

    @Override
    public int compareTo(Value other) {
        Objects.requireNonNull(other, "other must not be null");
        if (this.type != other.type) {
            throw new IllegalArgumentException(
                    "Cannot compare values of different types: " + this.type + " vs " + other.type
            );
        }
        if (this.isNull() || other.isNull()) {
            throw new IllegalStateException("Cannot compare NULL Value");
        }
        return switch (type) {
            case INT -> Integer.compare((Integer) raw, (Integer) other.raw);
            case BIGINT -> Long.compare((Long) raw, (Long) other.raw);
            case DOUBLE -> Double.compare((Double) raw, (Double) other.raw);
            case BOOLEAN -> Boolean.compare((Boolean) raw, (Boolean) other.raw);
            case VARCHAR -> ((String) raw).compareTo((String) other.raw);
        };
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Value other) || this.type != other.type) {
            return false;
        }
        if (this.raw == null || other.raw == null) {
            return this.raw == other.raw;
        }
        if (type == DataType.DOUBLE) {
            return Double.compare((Double) this.raw, (Double) other.raw) == 0;
        }
        return this.raw.equals(other.raw);
    }

    @Override
    public int hashCode() {
        if (raw == null) {
            return Objects.hash(type, true);
        }
        if (type == DataType.DOUBLE) {
            return Objects.hash(type, Double.hashCode((Double) raw));
        }
        return Objects.hash(type, raw);
    }

    @Override
    public String toString() {
        return raw == null ? "NULL(" + type + ")" : String.valueOf(raw);
    }

    private void requireNonNullType(DataType expected) {
        if (this.type != expected) {
            throw new IllegalStateException("Expected " + expected + " value, but was " + this.type);
        }
        if (this.raw == null) {
            throw new IllegalStateException("Value of type " + expected + " is NULL");
        }
    }
}
