package com.minidb.gui.session;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable summary of a SQL script run, preserving completed statement outcomes even when a later statement fails.
 */
public record ScriptExecutionReport(
        List<StatementOutcome> outcomes,
        Throwable failure,
        CatalogSnapshot catalog,
        long totalElapsedNanos
) {

    public ScriptExecutionReport {
        outcomes = List.copyOf(outcomes);
        Objects.requireNonNull(catalog, "catalog must not be null");
    }

    public boolean isSuccess() {
        return failure == null;
    }

    public Optional<Throwable> failureOptional() {
        return Optional.ofNullable(failure);
    }
}
