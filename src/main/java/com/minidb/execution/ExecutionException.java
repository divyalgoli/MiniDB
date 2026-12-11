package com.minidb.execution;

/**
 * Thrown during SQL expression evaluation or physical query execution
 * (e.g., division by zero, integer overflow, or runtime constraint violation).
 */
public class ExecutionException extends RuntimeException {

    public ExecutionException(String message) {
        super(message);
    }

    public ExecutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
