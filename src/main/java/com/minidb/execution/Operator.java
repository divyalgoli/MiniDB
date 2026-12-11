package com.minidb.execution;

import java.io.IOException;

/**
 * Volcano-style pull-based row-producing operator used by {@code SELECT} and DML scan pipelines.
 */
public interface Operator extends AutoCloseable {

    void open() throws IOException;

    /**
     * Pulls the next row, or returns {@code null} when exhausted.
     */
    OperatorRow next() throws IOException;

    /**
     * Releases any child operators and resources. Must be idempotent even if {@link #open()} failed.
     */
    @Override
    void close() throws IOException;
}
