package com.minidb.execution;

/**
 * Result of an {@code INSERT}, {@code UPDATE}, or {@code DELETE} statement.
 *
 * @param affectedRows number of inserted, updated, or deleted rows
 */
public record UpdateResult(int affectedRows) implements ExecutionResult {
}
