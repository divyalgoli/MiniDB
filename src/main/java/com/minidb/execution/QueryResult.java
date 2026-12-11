package com.minidb.execution;

import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;

import java.util.List;
import java.util.Objects;

/**
 * Materialized result of a {@code SELECT} query containing the output {@link Schema} and rows.
 */
public record QueryResult(Schema schema, List<Tuple> rows) implements ExecutionResult {

    public QueryResult {
        Objects.requireNonNull(schema, "schema must not be null");
        rows = List.copyOf(rows);
    }
}
