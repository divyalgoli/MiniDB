package com.minidb.execution;

import com.minidb.catalog.Tuple;
import com.minidb.common.RID;

import java.util.Objects;

/**
 * Row flowing through Volcano {@link Operator} pipelines.
 *
 * @param rid   physical record identifier (non-null for base table scans/filters, {@code null} after projection)
 * @param tuple row tuple
 */
public record OperatorRow(RID rid, Tuple tuple) {

    public OperatorRow {
        Objects.requireNonNull(tuple, "tuple must not be null");
    }
}
