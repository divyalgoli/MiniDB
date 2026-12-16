package com.minidb.tx;

/**
 * Thrown when Wait-For Graph cycle detection selects the requesting transaction as deadlock victim.
 */
public final class DeadlockException extends TransactionException {

    public DeadlockException(String message) {
        super(message);
    }
}
