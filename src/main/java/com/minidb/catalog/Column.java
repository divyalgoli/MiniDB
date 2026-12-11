package com.minidb.catalog;

import com.minidb.common.Constants;
import com.minidb.common.Utf8Codec;

import java.util.Locale;
import java.util.Objects;

/**
 * Immutable column definition within a {@link Schema}.
 *
 * <p>Equality and hashing normalize column names with {@link Locale#ROOT} lowercase comparison
 * while preserving the declared display name.
 *
 * @param name      non-blank column name
 * @param type      column {@link DataType}
 * @param maxLength fixed byte width for fixed-length types, or max UTF-8 byte length for {@link DataType#VARCHAR}
 * @param nullable  whether {@code NULL} values are permitted
 */
public record Column(String name, DataType type, int maxLength, boolean nullable) {

    public Column {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Column name must not be null or blank");
        }
        Utf8Codec.encode(name);
        Objects.requireNonNull(type, "Column type must not be null");

        if (type.isFixedLength()) {
            maxLength = type.getFixedSizeBytes();
        } else {
            if (maxLength <= 0 || maxLength > Constants.PAGE_SIZE) {
                throw new IllegalArgumentException(
                        "VARCHAR maxLength must be in [1, " + Constants.PAGE_SIZE + "], got " + maxLength
                );
            }
        }
    }

    public static Column of(String name, DataType type) {
        return createFixedColumn(name, type, true);
    }

    public static Column notNull(String name, DataType type) {
        return createFixedColumn(name, type, false);
    }

    public static Column varchar(String name, int maxLength, boolean nullable) {
        return new Column(name, DataType.VARCHAR, maxLength, nullable);
    }

    private static Column createFixedColumn(String name, DataType type, boolean nullable) {
        Objects.requireNonNull(type, "Column type must not be null");
        if (!type.isFixedLength()) {
            throw new IllegalArgumentException("Use Column.varchar(name, maxLength, nullable) for VARCHAR columns");
        }
        return new Column(name, type, type.getFixedSizeBytes(), nullable);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Column other)) {
            return false;
        }
        return this.maxLength == other.maxLength
                && this.nullable == other.nullable
                && this.type == other.type
                && this.name.toLowerCase(Locale.ROOT).equals(other.name.toLowerCase(Locale.ROOT));
    }

    @Override
    public int hashCode() {
        return Objects.hash(name.toLowerCase(Locale.ROOT), type, maxLength, nullable);
    }
}
