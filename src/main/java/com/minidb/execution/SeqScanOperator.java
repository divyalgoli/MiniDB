package com.minidb.execution;

import com.minidb.catalog.TableHeap;
import com.minidb.catalog.TableIterator;
import com.minidb.catalog.TableRecord;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

/**
 * Volcano sequential-scan operator yielding every active {@link TableRecord} with its {@code RID}.
 */
public final class SeqScanOperator implements Operator {

    private final TableHeap tableHeap;
    private TableIterator iterator;

    public SeqScanOperator(TableHeap tableHeap) {
        this.tableHeap = Objects.requireNonNull(tableHeap, "tableHeap must not be null");
    }

    @Override
    public void open() {
        this.iterator = tableHeap.iterator();
    }

    @Override
    public OperatorRow next() throws IOException {
        if (iterator == null) {
            throw new IllegalStateException("SeqScanOperator is not open");
        }
        try {
            if (!iterator.hasNext()) {
                return null;
            }
            TableRecord rec = iterator.next();
            return new OperatorRow(rec.rid(), rec.tuple());
        } catch (UncheckedIOException ex) {
            throw ex.getCause();
        }
    }

    @Override
    public void close() {
        this.iterator = null;
    }
}
