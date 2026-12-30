package com.minidb.gui.session;

import com.minidb.catalog.Column;
import com.minidb.catalog.Schema;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.execution.DdlResult;
import com.minidb.execution.ExecutionResult;
import com.minidb.execution.QueryResult;
import com.minidb.execution.UpdateResult;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Immutable outcome produced for a single executed SQL statement on the session thread.
 */
public sealed interface StatementOutcome
        permits StatementOutcome.QueryOutcome, StatementOutcome.UpdateOutcome, StatementOutcome.DdlOutcome {

    long elapsedNanos();

    record QueryOutcome(ResultGridSnapshot grid, long elapsedNanos) implements StatementOutcome {
        public QueryOutcome {
            Objects.requireNonNull(grid, "grid must not be null");
        }
    }

    record UpdateOutcome(int affectedRows, long elapsedNanos) implements StatementOutcome {
    }

    record DdlOutcome(String message, long elapsedNanos) implements StatementOutcome {
        public DdlOutcome {
            Objects.requireNonNull(message, "message must not be null");
        }
    }

    /**
     * Immutable materialized tabular grid where SQL {@code NULL} cells are represented as Java {@code null}.
     */
    record ResultGridSnapshot(List<CatalogSnapshot.ColumnSnapshot> columns, List<List<String>> rows) {

        public ResultGridSnapshot {
            columns = List.copyOf(columns);
            List<List<String>> frozenRows = new ArrayList<>(rows.size());
            for (List<String> row : rows) {
                frozenRows.add(Collections.unmodifiableList(new ArrayList<>(row)));
            }
            rows = Collections.unmodifiableList(frozenRows);
        }

        public int columnCount() {
            return columns.size();
        }

        public int rowCount() {
            return rows.size();
        }
    }

    static StatementOutcome fromExecutionResult(ExecutionResult result, long elapsedNanos) {
        Objects.requireNonNull(result, "result must not be null");
        return switch (result) {
            case QueryResult(Schema schema, List<Tuple> tuples) ->
                    new QueryOutcome(snapshotGrid(schema, tuples), elapsedNanos);
            case UpdateResult(int affected) -> new UpdateOutcome(affected, elapsedNanos);
            case DdlResult(String message) -> new DdlOutcome(message, elapsedNanos);
        };
    }

    private static ResultGridSnapshot snapshotGrid(Schema schema, List<Tuple> tuples) {
        int colCount = schema.getColumnCount();
        List<CatalogSnapshot.ColumnSnapshot> colSnapshots = new ArrayList<>(colCount);
        for (int c = 0; c < colCount; c++) {
            Column col = schema.getColumn(c);
            colSnapshots.add(new CatalogSnapshot.ColumnSnapshot(
                    col.name(), col.type(), col.maxLength(), col.nullable()));
        }

        List<List<String>> rows = new ArrayList<>(tuples.size());
        for (Tuple tuple : tuples) {
            List<String> cells = new ArrayList<>(colCount);
            for (int c = 0; c < colCount; c++) {
                Value value = tuple.getValue(c);
                cells.add(value.isNull() ? null : value.toString());
            }
            rows.add(cells);
        }
        return new ResultGridSnapshot(colSnapshots, rows);
    }
}
