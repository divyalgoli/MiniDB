package com.minidb.catalog;

import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import com.minidb.storage.SlottedPage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Manages a doubly-linked chain of {@link SlottedPage} frames in {@link BufferPoolManager}
 * storing {@link Tuple} records for a single {@link Schema}.
 *
 * <p><strong>Lock ordering:</strong> {@code tableLock -> BufferPoolManager.poolLock -> Page.latch -> DiskManager}.
 * Never holds more than one pinned frame at a time (supports {@code BufferPoolManager} capacity {@code >= 1}).
 */
public final class TableHeap implements Iterable<TableRecord> {

    public static final int MAX_TUPLE_BYTES = Constants.PAGE_SIZE - SlottedPage.HEADER_SIZE - SlottedPage.SLOT_SIZE;

    private final BufferPoolManager bpm;
    private final Schema schema;
    private final int firstPageId;
    private final PageOwnership pageRegistry;
    private final Set<Integer> ownedPageIds;
    private final ReentrantLock tableLock = new ReentrantLock();

    private int lastPageId;
    private boolean unusable;

    private TableHeap(
            BufferPoolManager bpm,
            Schema schema,
            int firstPageId,
            int lastPageId,
            Set<Integer> ownedPageIds,
            PageOwnership pageRegistry
    ) {
        this.bpm = bpm;
        this.schema = schema;
        this.firstPageId = firstPageId;
        this.lastPageId = lastPageId;
        this.ownedPageIds = new HashSet<>(ownedPageIds);
        this.pageRegistry = pageRegistry;
        this.unusable = false;
    }

    public static TableHeap create(BufferPoolManager bpm, Schema schema) throws IOException {
        return create(bpm, schema, new PageOwnershipRegistry());
    }

    public static TableHeap create(BufferPoolManager bpm, Schema schema, PageOwnership registry) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(registry, "registry must not be null");

        Page firstPage = bpm.newPage();
        int firstPageId = firstPage.getPageId();
        boolean claimed = false;
        try {
            registry.claimPage(firstPageId);
            claimed = true;
            firstPage.lockWrite();
            try {
                SlottedPage.init(firstPage);
            } finally {
                firstPage.unlockWrite();
            }
            return new TableHeap(bpm, schema, firstPageId, firstPageId, Set.of(firstPageId), registry);
        } catch (RuntimeException | Error ex) {
            if (claimed) {
                registry.releasePage(firstPageId);
            }
            throw ex;
        } finally {
            bpm.unpinPage(firstPageId, false);
        }
    }

    public static TableHeap open(BufferPoolManager bpm, Schema schema, int firstPageId) throws IOException {
        return open(bpm, schema, firstPageId, new PageOwnershipRegistry());
    }

    public static TableHeap open(
            BufferPoolManager bpm,
            Schema schema,
            int firstPageId,
            PageOwnership registry
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(registry, "registry must not be null");
        if (firstPageId < 0) {
            throw new IllegalArgumentException("firstPageId must be >= 0, got " + firstPageId);
        }

        Set<Integer> visited = new HashSet<>();
        int currentPageId = firstPageId;
        int expectedPrev = Constants.INVALID_PAGE_ID;

        while (currentPageId != Constants.INVALID_PAGE_ID) {
            if (currentPageId < 0) {
                throw new IllegalStateException("Corrupted table page link: negative pageId=" + currentPageId);
            }
            if (!visited.add(currentPageId)) {
                throw new IllegalStateException("Cycle detected in table page chain at page " + currentPageId);
            }
            registry.claimPage(currentPageId);

            int nextPageId;
            Page page = bpm.fetchPage(currentPageId);
            try {
                page.lockRead();
                try {
                    SlottedPage sp = SlottedPage.open(page);
                    if (sp.getPrevPageId() != expectedPrev) {
                        throw new IllegalStateException(
                                "Corrupted prevPageId on page " + currentPageId
                                        + ": expected " + expectedPrev + ", got " + sp.getPrevPageId()
                        );
                    }
                    nextPageId = sp.getNextPageId();
                    if (nextPageId != Constants.INVALID_PAGE_ID && nextPageId < 0) {
                        throw new IllegalStateException(
                                "Corrupted nextPageId on page " + currentPageId + ": " + nextPageId
                        );
                    }
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currentPageId, false);
            }

            expectedPrev = currentPageId;
            currentPageId = nextPageId;
        }

        return new TableHeap(bpm, schema, firstPageId, expectedPrev, visited, registry);
    }

    public Schema getSchema() {
        return schema;
    }

    public int getFirstPageId() {
        return firstPageId;
    }

    /**
     * Inserts {@code tuple} into this table, appending to the tail page or allocating and
     * linking a new tail page when full.
     */
    public RID insertTuple(Tuple tuple) throws IOException {
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(tuple, "tuple must not be null");
            validateTupleSchema(tuple);
            byte[] serialized = tuple.serialize();
            if (serialized.length > MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized tuple length " + serialized.length
                                + " exceeds single-page limit of " + MAX_TUPLE_BYTES + " bytes"
                );
            }
            return insertSerializedLocked(serialized);
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Reads the tuple at {@code rid}, validating that {@code rid} belongs to this table.
     */
    public Optional<Tuple> getTuple(RID rid) throws IOException {
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(rid, "rid must not be null");
            validateOwnedRid(rid);

            Page page = bpm.fetchPage(rid.pageId());
            try {
                page.lockRead();
                try {
                    SlottedPage sp = SlottedPage.open(page);
                    Optional<byte[]> raw = sp.getRecord(rid.slotId());
                    return raw.map(bytes -> Tuple.deserialize(bytes, schema));
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(rid.pageId(), false);
            }
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Updates the tuple at {@code rid} in place when space permits, or relocates it to a new
     * slot/page. If deletion of the original record fails after relocation, attempts a
     * best-effort rollback of the relocated record and enters fail-stop if rollback fails.
     */
    public RID updateTuple(RID rid, Tuple newTuple) throws IOException {
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(rid, "rid must not be null");
            Objects.requireNonNull(newTuple, "newTuple must not be null");
            validateTupleSchema(newTuple);
            byte[] serialized = newTuple.serialize();
            if (serialized.length > MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized tuple length " + serialized.length
                                + " exceeds single-page limit of " + MAX_TUPLE_BYTES + " bytes"
                );
            }
            validateOwnedRid(rid);

            boolean updatedInPlace;
            Page page = bpm.fetchPage(rid.pageId());
            try {
                page.lockWrite();
                try {
                    SlottedPage sp = SlottedPage.open(page);
                    updatedInPlace = sp.updateRecord(rid.slotId(), serialized);
                } finally {
                    page.unlockWrite();
                }
            } finally {
                bpm.unpinPage(rid.pageId(), false);
            }

            if (updatedInPlace) {
                return rid;
            }

            RID newRid = insertSerializedLocked(serialized);
            try {
                deleteRecordAt(rid);
                return newRid;
            } catch (IOException | RuntimeException primaryEx) {
                try {
                    deleteRecordAt(newRid);
                } catch (IOException | RuntimeException rollbackEx) {
                    primaryEx.addSuppressed(rollbackEx);
                    this.unusable = true;
                }
                throw primaryEx;
            }
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Deletes the tuple at {@code rid}, validating that {@code rid} belongs to this table.
     */
    public boolean deleteTuple(RID rid) throws IOException {
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(rid, "rid must not be null");
            validateOwnedRid(rid);
            return deleteRecordAt(rid);
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Returns all active {@link TableRecord}s in this table in physical page-chain order.
     */
    public List<TableRecord> scanAll() throws IOException {
        List<TableRecord> results = new ArrayList<>();
        try {
            TableIterator it = iterator();
            while (it.hasNext()) {
                results.add(it.next());
            }
            return results;
        } catch (UncheckedIOException ex) {
            throw ex.getCause();
        }
    }

    @Override
    public TableIterator iterator() {
        tableLock.lock();
        try {
            ensureUsable();
            return new TableIterator(this);
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Returns {@code true} if this {@code TableHeap} entered a fail-stop state due to a failed
     * update rollback.
     */
    public boolean isUnusable() {
        tableLock.lock();
        try {
            return unusable;
        } finally {
            tableLock.unlock();
        }
    }

    PageScanResult scanPage(int pageId, int expectedPrevPageId, Set<Integer> visitedPages) throws IOException {
        tableLock.lock();
        try {
            ensureUsable();
            if (pageId < 0) {
                throw new IllegalStateException("Corrupted table page link: negative pageId=" + pageId);
            }
            if (!ownedPageIds.contains(pageId)) {
                throw new IllegalStateException(
                        "Corrupted table page link: page " + pageId + " is not owned by this table"
                );
            }
            if (!visitedPages.add(pageId)) {
                throw new IllegalStateException("Cycle detected in table page chain at page " + pageId);
            }

            Page page = bpm.fetchPage(pageId);
            try {
                page.lockRead();
                try {
                    SlottedPage sp = SlottedPage.open(page);
                    if (sp.getPrevPageId() != expectedPrevPageId) {
                        throw new IllegalStateException(
                                "Corrupted prevPageId on page " + pageId
                                        + ": expected " + expectedPrevPageId + ", got " + sp.getPrevPageId()
                        );
                    }
                    int next = sp.getNextPageId();
                    if (next != Constants.INVALID_PAGE_ID && next < 0) {
                        throw new IllegalStateException("Corrupted nextPageId on page " + pageId + ": " + next);
                    }

                    int slotCount = sp.getSlotCount();
                    List<TableRecord> records = new ArrayList<>();
                    for (int slotId = 0; slotId < slotCount; slotId++) {
                        Optional<byte[]> raw = sp.getRecord(slotId);
                        if (raw.isPresent()) {
                            Tuple tuple = Tuple.deserialize(raw.get(), schema);
                            records.add(new TableRecord(new RID(pageId, slotId), tuple));
                        }
                    }
                    return new PageScanResult(records, next);
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(pageId, false);
            }
        } finally {
            tableLock.unlock();
        }
    }

    private RID insertSerializedLocked(byte[] serialized) throws IOException {
        int currentTailId = lastPageId;
        Page tailPage = bpm.fetchPage(currentTailId);
        try {
            tailPage.lockWrite();
            try {
                SlottedPage sp = SlottedPage.open(tailPage);
                Optional<Integer> slot = sp.insertRecord(serialized);
                if (slot.isPresent()) {
                    return new RID(currentTailId, slot.get());
                }
            } finally {
                tailPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(currentTailId, false);
        }

        // Tail page was full. Allocate, initialize, and populate the new page before linking it.
        Page newPage = bpm.newPage();
        int newPageId = newPage.getPageId();
        boolean claimed = false;
        int assignedSlot;
        try {
            pageRegistry.claimPage(newPageId);
            claimed = true;

            newPage.lockWrite();
            try {
                SlottedPage newSp = SlottedPage.init(newPage);
                newSp.setPrevPageId(currentTailId);
                assignedSlot = newSp.insertRecord(serialized)
                        .orElseThrow(() -> new IllegalStateException("Fresh slotted page rejected valid tuple"));
            } finally {
                newPage.unlockWrite();
            }
        } catch (RuntimeException | Error ex) {
            if (claimed) {
                pageRegistry.releasePage(newPageId);
            }
            throw ex;
        } finally {
            bpm.unpinPage(newPageId, false);
        }

        // Link old tail -> new page only after the new page is ready.
        try {
            Page oldTail = bpm.fetchPage(currentTailId);
            try {
                oldTail.lockWrite();
                try {
                    SlottedPage oldSp = SlottedPage.open(oldTail);
                    if (oldSp.getNextPageId() != Constants.INVALID_PAGE_ID) {
                        throw new IllegalStateException(
                                "Corrupted tail page " + currentTailId + ": nextPageId=" + oldSp.getNextPageId()
                        );
                    }
                    oldSp.setNextPageId(newPageId);
                } finally {
                    oldTail.unlockWrite();
                }
            } finally {
                bpm.unpinPage(currentTailId, false);
            }
        } catch (IOException | RuntimeException | Error ex) {
            pageRegistry.releasePage(newPageId);
            throw ex;
        }

        this.lastPageId = newPageId;
        this.ownedPageIds.add(newPageId);
        return new RID(newPageId, assignedSlot);
    }

    private boolean deleteRecordAt(RID rid) throws IOException {
        Page page = bpm.fetchPage(rid.pageId());
        try {
            page.lockWrite();
            try {
                return SlottedPage.open(page).deleteRecord(rid.slotId());
            } finally {
                page.unlockWrite();
            }
        } finally {
            bpm.unpinPage(rid.pageId(), false);
        }
    }

    private void validateTupleSchema(Tuple tuple) {
        if (!this.schema.equals(tuple.getSchema())) {
            throw new IllegalArgumentException("Tuple schema does not match table schema");
        }
    }

    private void validateOwnedRid(RID rid) {
        if (!ownedPageIds.contains(rid.pageId())) {
            throw new IllegalArgumentException("RID " + rid + " does not belong to this table");
        }
    }

    private void ensureUsable() {
        if (unusable) {
            throw new IllegalStateException(
                    "TableHeap is in an inconsistent fail-stop state after a failed update rollback"
            );
        }
    }

    record PageScanResult(List<TableRecord> records, int nextPageId) {
    }
}
