package com.minidb.execution;

import java.io.IOException;

/**
 * Internal execution contract for DML and DDL statements producing an {@link ExecutionResult}.
 */
interface StatementExecutor {
    ExecutionResult execute() throws IOException;
}
