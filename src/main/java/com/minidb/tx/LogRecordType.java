package com.minidb.tx;

/**
 * Permanent binary WAL record type identifiers.
 */
public enum LogRecordType {
    BEGIN((byte) 1),
    COMMIT((byte) 2),
    ABORT((byte) 3),
    TX_END((byte) 4),
    PAGE_ALLOCATE((byte) 5),
    PAGE_WRITE((byte) 6),
    CLR((byte) 7),
    CHECKPOINT_END((byte) 8);

    private final byte code;

    LogRecordType(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static LogRecordType fromCode(byte code) {
        return switch (code) {
            case 1 -> BEGIN;
            case 2 -> COMMIT;
            case 3 -> ABORT;
            case 4 -> TX_END;
            case 5 -> PAGE_ALLOCATE;
            case 6 -> PAGE_WRITE;
            case 7 -> CLR;
            case 8 -> CHECKPOINT_END;
            default -> throw new IllegalArgumentException("Unknown WAL record type code: " + code);
        };
    }
}
