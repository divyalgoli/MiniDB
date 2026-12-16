package com.minidb.tx;

/**
 * Runtime exception for invalid transaction lifecycle, thread-ownership, savepoint, or locking operations.
 */
public class TransactionException extends RuntimeException {

    public TransactionException(String message) {
        super(message);
    }

    public TransactionException(String message, Throwable cause) {
        super(message, cause);
    }
}
