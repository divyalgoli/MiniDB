package com.minidb.catalog;

/**
 * Supported column data types with permanent binary type codes for on-disk metadata.
 */
public enum DataType {
    INT((byte) 1, 4),
    BIGINT((byte) 2, 8),
    DOUBLE((byte) 3, 8),
    BOOLEAN((byte) 4, 1),
    VARCHAR((byte) 5, -1);

    private final byte code;
    private final int fixedSizeBytes;

    DataType(byte code, int fixedSizeBytes) {
        this.code = code;
        this.fixedSizeBytes = fixedSizeBytes;
    }

    /**
     * Returns the stable binary identifier persisted for this type.
     */
    public byte getCode() {
        return code;
    }

    /**
     * Returns the fixed byte width for fixed-length types, or {@code -1} for {@link #VARCHAR}.
     */
    public int getFixedSizeBytes() {
        return fixedSizeBytes;
    }

    /**
     * Returns {@code true} if values of this type occupy a fixed number of bytes.
     */
    public boolean isFixedLength() {
        return fixedSizeBytes > 0;
    }

    /**
     * Resolves a {@link DataType} from its permanent binary type code.
     *
     * @param code persisted binary type code
     * @return matching {@link DataType}
     * @throws IllegalArgumentException if {@code code} does not match any supported type
     */
    public static DataType fromCode(byte code) {
        return switch (code) {
            case 1 -> INT;
            case 2 -> BIGINT;
            case 3 -> DOUBLE;
            case 4 -> BOOLEAN;
            case 5 -> VARCHAR;
            default -> throw new IllegalArgumentException("Unknown DataType code: " + code);
        };
    }
}
