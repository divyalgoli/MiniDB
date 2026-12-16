package com.minidb.tx;

/**
 * Immutable positive transaction identifier ({@code value >= 1}; {@code 0} is reserved for system WAL records).
 */
public record TransactionId(long value) {

    public TransactionId {
        if (value < 1L) {
            throw new IllegalArgumentException("TransactionId must be >= 1, got " + value);
        }
    }

    @Override
    public String toString() {
        return "tx-" + value;
    }
}
