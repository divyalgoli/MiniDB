package com.minidb.execution;

import com.minidb.catalog.TableHeap;
import com.minidb.catalog.Tuple;
import com.minidb.common.RID;
import com.minidb.index.BPlusTree;
import com.minidb.index.IndexRange;
import com.minidb.tx.Transaction;
import com.minidb.tx.TxRuntime;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Volcano index-scan operator retrieving matching {@code RID}s via {@link BPlusTree#rangeScan}
 * and loading live tuples from {@link TableHeap}.
 */
public final class IndexScanOperator implements Operator {

    private final TableHeap tableHeap;
    private final BPlusTree tree;
    private final IndexRange range;

    private List<RID> matchingRids;
    private int cursor;
    private long openTxnId = -1L;

    public IndexScanOperator(TableHeap tableHeap, BPlusTree tree, IndexRange range) {
        this.tableHeap = Objects.requireNonNull(tableHeap, "tableHeap must not be null");
        this.tree = Objects.requireNonNull(tree, "tree must not be null");
        this.range = Objects.requireNonNull(range, "range must not be null");
    }

    @Override
    public void open() throws IOException {
        TxRuntime txRuntime = resolveTxRuntime();
        if (txRuntime != null) {
            Transaction tx = txRuntime.manager().requireActiveTransaction();
            this.openTxnId = tx.getId().value();
        } else {
            this.openTxnId = -1L;
        }
        if (range.isStaticallyEmpty()) {
            // Even when the range is statically empty, keep WAL tx check above enforced.
            this.matchingRids = List.of();
        } else {
            this.matchingRids = tree.rangeScan(range);
        }
        this.cursor = 0;
    }

    @Override
    public OperatorRow next() throws IOException {
        if (matchingRids == null) {
            throw new IllegalStateException("IndexScanOperator is not open");
        }
        TxRuntime txRuntime = resolveTxRuntime();
        if (txRuntime != null) {
            Transaction tx = txRuntime.manager().requireActiveTransaction();
            if (tx.getId().value() != openTxnId) {
                throw new IllegalStateException(
                        "Active transaction changed during IndexScanOperator iteration"
                );
            }
        }
        while (cursor < matchingRids.size()) {
            RID rid = matchingRids.get(cursor++);
            Tuple tuple = tableHeap.getTuple(rid).orElseThrow(() ->
                    new IllegalStateException("Dangling index RID encountered during IndexScan: " + rid)
            );
            return new OperatorRow(rid, tuple);
        }
        return null;
    }

    @Override
    public void close() {
        this.matchingRids = null;
        this.cursor = 0;
        this.openTxnId = -1L;
    }

    private TxRuntime resolveTxRuntime() {
        TxRuntime treeTx = tree.getTxRuntime();
        TxRuntime heapTx = tableHeap.getTxRuntime();
        if (treeTx != null && heapTx != null && treeTx != heapTx) {
            throw new IllegalStateException("BPlusTree and TableHeap must share the same TxRuntime");
        }
        return treeTx != null ? treeTx : heapTx;
    }
}
