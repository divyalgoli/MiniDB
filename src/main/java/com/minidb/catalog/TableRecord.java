package com.minidb.catalog;

import com.minidb.common.RID;

import java.util.Objects;

/**
 * Pairs a materialized {@link Tuple} with its physical {@link RID} inside a {@link TableHeap}.
 *
 * @param rid   physical record identifier
 * @param tuple deserialized row values
 */
public record TableRecord(RID rid, Tuple tuple) {

    public TableRecord {
        Objects.requireNonNull(rid, "rid must not be null");
        Objects.requireNonNull(tuple, "tuple must not be null");
    }
}
