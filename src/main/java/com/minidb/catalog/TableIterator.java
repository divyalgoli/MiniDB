package com.minidb.catalog;

import com.minidb.common.Constants;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Page-at-a-time snapshot iterator over active {@link TableRecord} entries in a {@link TableHeap}.
 *
 * <p>Each page is fetched, read-latched, materialized into a per-page batch, and immediately
 * unpinned before yielding records so callers never hold pins or latches across iterations.
 */
public final class TableIterator implements Iterator<TableRecord> {

    private final TableHeap tableHeap;
    private final Set<Integer> visitedPages = new HashSet<>();
    private final List<TableRecord> currentBatch = new ArrayList<>();
    private final long openTxnId;

    private int nextPageId;
    private int expectedPrevPageId = Constants.INVALID_PAGE_ID;
    private int batchIndex = 0;

    TableIterator(TableHeap tableHeap, long openTxnId) {
        this.tableHeap = tableHeap;
        this.openTxnId = openTxnId;
        this.nextPageId = tableHeap.getFirstPageId();
    }

    @Override
    public boolean hasNext() {
        tableHeap.verifyActiveScanTransaction(openTxnId);
        while (batchIndex >= currentBatch.size()) {
            if (nextPageId == Constants.INVALID_PAGE_ID) {
                return false;
            }
            loadNextNonEmptyPage();
        }
        return true;
    }

    @Override
    public TableRecord next() {
        if (!hasNext()) {
            throw new NoSuchElementException("No more records in table");
        }
        return currentBatch.get(batchIndex++);
    }

    private void loadNextNonEmptyPage() {
        currentBatch.clear();
        batchIndex = 0;
        try {
            TableHeap.PageScanResult result = tableHeap.scanPage(nextPageId, expectedPrevPageId, visitedPages);
            currentBatch.addAll(result.records());
            expectedPrevPageId = nextPageId;
            nextPageId = result.nextPageId();
        } catch (IOException ex) {
            throw new UncheckedIOException("I/O failure scanning table page " + nextPageId, ex);
        }
    }
}
