package com.minidb.execution;

/**
 * Sealed result returned by {@link ExecutionEngine#execute} for queries, DML, and DDL.
 */
public sealed interface ExecutionResult permits QueryResult, UpdateResult, DdlResult {
}
