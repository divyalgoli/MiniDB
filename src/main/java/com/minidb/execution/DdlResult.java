package com.minidb.execution;

import java.util.Objects;

/**
 * Result of a DDL statement such as {@code CREATE TABLE}.
 *
 * @param message human-readable confirmation message
 */
public record DdlResult(String message) implements ExecutionResult {

    public DdlResult {
        Objects.requireNonNull(message, "message must not be null");
    }
}
