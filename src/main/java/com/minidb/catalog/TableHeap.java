package com.minidb.catalog;

import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import com.minidb.storage.SlottedPage;
import com.minidb.tx.AllocationResult;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxPageMutator;
import com.minidb.tx.TxRuntime;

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
    private final TxRuntime txRuntime;
    private final LockResource lockResource;
    private final DirectTxPolicy txPolicy;

    private int lastPageId;
    private boolean unusable;

    private TableHeap(
            BufferPoolManager bpm,
            Schema schema,
            int firstPageId,
            int lastPageId,
            Set<Integer> ownedPageIds,
            PageOwnership pageRegistry,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) {
        this.bpm = bpm;
        this.schema = schema;
        this.firstPageId = firstPageId;
        this.lastPageId = lastPageId;
        this.ownedPageIds = new HashSet<>(ownedPageIds);
        this.pageRegistry = pageRegistry;
        this.txRuntime = txRuntime;
        this.lockResource = lockResource;
        this.txPolicy = txPolicy;
        this.unusable = false;
    }

    public static TableHeap create(BufferPoolManager bpm, Schema schema) throws IOException {
        return create(bpm, schema, new PageOwnershipRegistry());
    }

    public static TableHeap create(BufferPoolManager bpm, Schema schema, PageOwnership registry) throws IOException {
        return create(bpm, schema, registry, null, null, DirectTxPolicy.NONE, false);
    }

    public static TableHeap create(
            BufferPoolManager bpm,
            Schema schema,
            PageOwnership registry,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) throws IOException {
        return create(bpm, schema, registry, txRuntime, lockResource, txPolicy, true);
    }

    public static TableHeap create(
            BufferPoolManager bpm,
            Schema schema,
            PageOwnership registry,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            boolean registerReconciler
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(registry, "registry must not be null");
        validateTxConfig(bpm, txRuntime, lockResource, txPolicy);

        if (txRuntime == null) {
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
                return new TableHeap(bpm, schema, firstPageId, firstPageId, Set.of(firstPageId),
                        registry, null, null, DirectTxPolicy.NONE);
            } catch (RuntimeException | Error ex) {
                if (claimed) {
                    registry.releasePage(firstPageId);
                }
                throw ex;
            } finally {
                bpm.unpinPage(firstPageId, false);
            }
        }

        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        int[] allocatedFirstPage = {Constants.INVALID_PAGE_ID};
        boolean[] claimed = {false};
        try {
            if (txManager.getLockManager().getHeldMode(tx.getId(), lockResource).orElse(null) != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, lockResource);
            }
            AllocationResult<Void> alloc = txRuntime.mutator().allocate(tx, lockResource, scratch -> {
                SlottedPage.init(scratch);
                return null;
            });
            allocatedFirstPage[0] = alloc.pageId();
            registry.claimPage(alloc.pageId());
            claimed[0] = true;

            TableHeap heap = new TableHeap(
                    bpm, schema, alloc.pageId(), alloc.pageId(), Set.of(alloc.pageId()),
                    registry, txRuntime, lockResource, txPolicy
            );
            if (ownedTx) {
                txManager.commit(tx);
            }
            if (registerReconciler) {
                heap.registerOwnReconciler();
            }
            return heap;
        } catch (IOException | RuntimeException | Error ex) {
            handleTxFailure(txManager, tx, ownedTx, savepoint, ex);
            boolean cleanRollback = !txManager.isFailStop()
                    && (ownedTx
                            ? tx.getState() == TransactionState.ABORTED
                            : (tx.getState() == TransactionState.ACTIVE && !txManager.isDeferredStatementRollback()));
            if (cleanRollback && claimed[0]) {
                try {
                    if (isSlottedPageHeaderZeroed(bpm, allocatedFirstPage[0])) {
                        registry.releasePage(allocatedFirstPage[0]);
                    } else {
                        ex.addSuppressed(new IllegalStateException(
                                "Rolled-back TableHeap first page " + allocatedFirstPage[0]
                                        + " is still initialized on disk"
                        ));
                    }
                } catch (Throwable cleanupEx) {
                    ex.addSuppressed(cleanupEx);
                }
            }
            throw ex;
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
        return open(bpm, schema, firstPageId, registry, null, null, DirectTxPolicy.NONE, false);
    }

    public static TableHeap open(
            BufferPoolManager bpm,
            Schema schema,
            int firstPageId,
            PageOwnership registry,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) throws IOException {
        return open(bpm, schema, firstPageId, registry, txRuntime, lockResource, txPolicy, true);
    }

    public static TableHeap open(
            BufferPoolManager bpm,
            Schema schema,
            int firstPageId,
            PageOwnership registry,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            boolean registerReconciler
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(schema, "schema must not be null");
        Objects.requireNonNull(registry, "registry must not be null");
        validateTxConfig(bpm, txRuntime, lockResource, txPolicy);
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

        TableHeap heap = new TableHeap(bpm, schema, firstPageId, expectedPrev, visited,
                registry, txRuntime, lockResource, txPolicy);
        if (txRuntime != null && registerReconciler) {
            heap.registerOwnReconciler();
        }
        return heap;
    }

    public Schema getSchema() {
        return schema;
    }

    public int getFirstPageId() {
        return firstPageId;
    }

    public TxRuntime getTxRuntime() {
        return txRuntime;
    }

    /**
     * Inserts {@code tuple} into this table, appending to the tail page or allocating and
     * linking a new tail page when full.
     */
    public RID insertTuple(Tuple tuple) throws IOException {
        byte[] serialized;
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(tuple, "tuple must not be null");
            validateTupleSchema(tuple);
            serialized = tuple.serialize();
            if (serialized.length > MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized tuple length " + serialized.length
                                + " exceeds single-page limit of " + MAX_TUPLE_BYTES + " bytes"
                );
            }
            if (txRuntime == null) {
                return insertSerializedLocked(serialized);
            }
        } finally {
            tableLock.unlock();
        }

        return runInExclusiveTx((tx, mutator) -> insertSerializedTxLocked(tx, mutator, serialized));
    }

    /**
     * Reads the tuple at {@code rid}, validating that {@code rid} belongs to this table.
     */
    public Optional<Tuple> getTuple(RID rid) throws IOException {
        if (txRuntime == null) {
            return readTupleLocked(rid);
        }
        return runInTx(LockMode.SHARED, (tx, mutator) -> readTupleLocked(rid));
    }

    private Optional<Tuple> readTupleLocked(RID rid) throws IOException {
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
        byte[] serialized;
        tableLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(rid, "rid must not be null");
            Objects.requireNonNull(newTuple, "newTuple must not be null");
            validateTupleSchema(newTuple);
            serialized = newTuple.serialize();
            if (serialized.length > MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized tuple length " + serialized.length
                                + " exceeds single-page limit of " + MAX_TUPLE_BYTES + " bytes"
                );
            }
            validateOwnedRid(rid);

            if (txRuntime == null) {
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
            }
        } finally {
            tableLock.unlock();
        }

        return runInExclusiveTx((tx, mutator) -> {
            validateOwnedRid(rid);
            boolean updatedInPlace = mutator.mutate(tx, lockResource, rid.pageId(), scratch ->
                    SlottedPage.open(scratch).updateRecord(rid.slotId(), serialized)).value();
            if (updatedInPlace) {
                return rid;
            }
            RID newRid = insertSerializedTxLocked(tx, mutator, serialized);
            deleteRecordAtTx(tx, mutator, rid);
            return newRid;
        });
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
            if (txRuntime == null) {
                return deleteRecordAt(rid);
            }
        } finally {
            tableLock.unlock();
        }

        return runInExclusiveTx((tx, mutator) -> {
            validateOwnedRid(rid);
            return deleteRecordAtTx(tx, mutator, rid);
        });
    }

    /**
     * Returns all active {@link TableRecord}s in this table in physical page-chain order.
     */
    public List<TableRecord> scanAll() throws IOException {
        if (txRuntime == null) {
            return scanAllDirect();
        }
        return runInTx(LockMode.SHARED, (tx, mutator) -> scanAllDirect());
    }

    /** Startup-only helper used while loading metadata before normal transactions start. */
    List<TableRecord> scanAllDirect() throws IOException {
        List<TableRecord> results = new ArrayList<>();
        TableIterator it = new TableIterator(this, -1L);
        try {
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
        long openTxnId = -1L;
        if (txRuntime != null) {
            TransactionManager txManager = txRuntime.manager();
            Transaction tx = txManager.requireActiveTransaction();
            LockMode held = txManager.getLockManager().getHeldMode(tx.getId(), lockResource).orElse(null);
            if (held == null) {
                try {
                    txManager.acquireSharedLock(tx, lockResource);
                } catch (IOException ex) {
                    throw new UncheckedIOException("Failed acquiring shared lock for table scan", ex);
                }
            }
            openTxnId = tx.getId().value();
        }
        tableLock.lock();
        try {
            ensureUsable();
            return new TableIterator(this, openTxnId);
        } finally {
            tableLock.unlock();
        }
    }

    void verifyActiveScanTransaction(long openTxnId) {
        if (txRuntime == null || openTxnId == -1L) {
            return;
        }
        Transaction tx = txRuntime.manager().requireActiveTransaction();
        if (tx.getId().value() != openTxnId) {
            throw new IllegalStateException("Active transaction changed during TableIterator scan");
        }
    }

    /**
     * Returns {@code true} if this {@code TableHeap} entered a fail-stop state due to a failed
     * update rollback.
     */
    public boolean isUnusable() {
        tableLock.lock();
        try {
            return unusable || (txRuntime != null && txRuntime.manager().isFailStop());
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

    private boolean deleteRecordAtTx(Transaction tx, TxPageMutator mutator, RID rid) throws IOException {
        return mutator.mutate(tx, lockResource, rid.pageId(),
                scratch -> SlottedPage.open(scratch).deleteRecord(rid.slotId())).value();
    }

    private RID insertSerializedTxLocked(Transaction tx, TxPageMutator mutator, byte[] serialized)
            throws IOException {
        int currentTailId = lastPageId;
        Optional<Integer> slot = mutator.mutate(tx, lockResource, currentTailId,
                scratch -> SlottedPage.open(scratch).insertRecord(serialized)).value();
        if (slot.isPresent()) {
            return new RID(currentTailId, slot.get());
        }

        AllocationResult<Integer> alloc = mutator.allocate(tx, lockResource, scratch -> {
            SlottedPage newSp = SlottedPage.init(scratch);
            newSp.setPrevPageId(currentTailId);
            return newSp.insertRecord(serialized)
                    .orElseThrow(() -> new IllegalStateException("Fresh slotted page rejected valid tuple"));
        });
        int newPageId = alloc.pageId();
        int assignedSlot = alloc.value();

        pageRegistry.claimPage(newPageId);
        this.ownedPageIds.add(newPageId);
        try {
            mutator.mutate(tx, lockResource, currentTailId, scratch -> {
                SlottedPage oldSp = SlottedPage.open(scratch);
                if (oldSp.getNextPageId() != Constants.INVALID_PAGE_ID) {
                    throw new IllegalStateException(
                            "Corrupted tail page " + currentTailId + ": nextPageId=" + oldSp.getNextPageId()
                    );
                }
                oldSp.setNextPageId(newPageId);
                return null;
            });
        } catch (IOException | RuntimeException | Error ex) {
            this.ownedPageIds.remove(newPageId);
            pageRegistry.releasePage(newPageId);
            throw ex;
        }

        this.lastPageId = newPageId;
        return new RID(newPageId, assignedSlot);
    }

    /**
     * Reconciles {@code ownedPageIds}, {@link PageOwnership}, and {@code lastPageId} by walking the
     * restored page chain from {@code firstPageId} after WAL rollback.
     */
    public void reconcileChainFromRoot() throws IOException {
        tableLock.lock();
        try {
            if (unusable) {
                return;
            }
            for (int pageId : ownedPageIds) {
                if (pageId != firstPageId) {
                    pageRegistry.releasePage(pageId);
                }
            }
            Set<Integer> restoredPages = new HashSet<>();
            int currentPageId = firstPageId;
            int expectedPrev = Constants.INVALID_PAGE_ID;
            while (currentPageId != Constants.INVALID_PAGE_ID) {
                if (currentPageId < 0 || !restoredPages.add(currentPageId)) {
                    this.unusable = true;
                    throw new IllegalStateException(
                            "Corrupted table page chain during rollback reconciliation at page " + currentPageId
                    );
                }
                if (currentPageId != firstPageId) {
                    pageRegistry.claimPage(currentPageId);
                }
                int nextPageId;
                Page page = bpm.fetchPage(currentPageId);
                try {
                    page.lockRead();
                    try {
                        SlottedPage sp = SlottedPage.open(page);
                        if (sp.getPrevPageId() != expectedPrev) {
                            this.unusable = true;
                            throw new IllegalStateException(
                                    "Corrupted prevPageId during reconciliation on page " + currentPageId
                                            + ": expected " + expectedPrev + ", got " + sp.getPrevPageId()
                            );
                        }
                        nextPageId = sp.getNextPageId();
                    } finally {
                        page.unlockRead();
                    }
                } finally {
                    bpm.unpinPage(currentPageId, false);
                }
                expectedPrev = currentPageId;
                currentPageId = nextPageId;
            }
            this.ownedPageIds.clear();
            this.ownedPageIds.addAll(restoredPages);
            this.lastPageId = expectedPrev;
        } catch (IOException | RuntimeException | Error ex) {
            this.unusable = true;
            throw ex;
        } finally {
            tableLock.unlock();
        }
    }

    void releaseAllOwnedPages() {
        tableLock.lock();
        try {
            for (int pageId : ownedPageIds) {
                pageRegistry.releasePage(pageId);
            }
            ownedPageIds.clear();
            this.unusable = true;
        } finally {
            tableLock.unlock();
        }
    }

    /**
     * Verifies that WAL rollback zeroed {@code firstPageId}'s slotted header before releasing
     * page claims for a lazily created heap whose creation was rolled back.
     */
    public void releaseRolledBackCreatePages() throws IOException {
        tableLock.lock();
        try {
            if (!isSlottedPageHeaderZeroed(bpm, firstPageId)) {
                this.unusable = true;
                throw new IllegalStateException(
                        "Rolled-back TableHeap first page " + firstPageId + " is still initialized on disk"
                );
            }
            for (int pageId : ownedPageIds) {
                pageRegistry.releasePage(pageId);
            }
            ownedPageIds.clear();
            this.unusable = true;
        } finally {
            tableLock.unlock();
        }
    }

    private static boolean isSlottedPageHeaderZeroed(BufferPoolManager bpm, int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                var buf = page.asByteBuffer();
                return buf.getLong(0) == 0L && buf.getLong(8) == 0L;
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    @FunctionalInterface
    private interface HeapTxWork<R> {
        R run(Transaction tx, TxPageMutator mutator) throws IOException;
    }

    private <R> R runInExclusiveTx(HeapTxWork<R> work) throws IOException {
        return runInTx(LockMode.EXCLUSIVE, work);
    }

    private <R> R runInTx(LockMode mode, HeapTxWork<R> work) throws IOException {
        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        try {
            LockMode held = txManager.getLockManager().getHeldMode(tx.getId(), lockResource).orElse(null);
            if (mode == LockMode.EXCLUSIVE) {
                if (held != LockMode.EXCLUSIVE) {
                    txManager.acquireExclusiveLock(tx, lockResource);
                }
            } else if (held == null) {
                txManager.acquireSharedLock(tx, lockResource);
            }
            R result;
            tableLock.lock();
            try {
                ensureUsable();
                result = work.run(tx, txRuntime.mutator());
            } finally {
                tableLock.unlock();
            }
            if (ownedTx) {
                txManager.commit(tx);
            }
            return result;
        } catch (IOException | RuntimeException | Error ex) {
            handleTxFailure(txManager, tx, ownedTx, savepoint, ex);
            if (!ownedTx && txManager.isFailStop()) {
                markUnusableOnFailStop();
            }
            throw ex;
        }
    }

    private void markUnusableOnFailStop() {
        tableLock.lock();
        try {
            this.unusable = true;
        } finally {
            tableLock.unlock();
        }
    }

    private void registerOwnReconciler() {
        txRuntime.manager().addRollbackReconciler((tx, full) -> {
            if (txRuntime.manager().getLockManager().getHeldMode(tx.getId(), lockResource).orElse(null)
                    == LockMode.EXCLUSIVE) {
                reconcileChainFromRoot();
            }
        });
    }

    private static void handleTxFailure(
            TransactionManager txManager,
            Transaction tx,
            boolean ownedTx,
            long savepoint,
            Throwable primary
    ) {
        if (ownedTx) {
            if (tx.getState() == TransactionState.ACTIVE && !txManager.isFailStop()) {
                try {
                    txManager.rollback(tx);
                } catch (Throwable rollbackEx) {
                    primary.addSuppressed(rollbackEx);
                }
            }
        } else if (tx.getState() == TransactionState.ACTIVE
                && !txManager.isFailStop()
                && !txManager.isDeferredStatementRollback()
                && tx.getLastLSN() > savepoint) {
            try {
                txManager.rollbackTo(tx, savepoint);
            } catch (Throwable rollbackEx) {
                primary.addSuppressed(rollbackEx);
            }
        }
    }

    private static void validateTxConfig(
            BufferPoolManager bpm,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) {
        Objects.requireNonNull(txPolicy, "txPolicy must not be null");
        if (txRuntime == null) {
            if (txPolicy != DirectTxPolicy.NONE || lockResource != null) {
                throw new IllegalArgumentException("lockResource/AUTO_COMMIT requires a non-null TxRuntime");
            }
            return;
        }
        if (txPolicy != DirectTxPolicy.AUTO_COMMIT) {
            throw new IllegalArgumentException("Transactional TableHeap requires DirectTxPolicy.AUTO_COMMIT");
        }
        if (lockResource == null) {
            throw new IllegalArgumentException("Transactional TableHeap requires a non-null LockResource");
        }
        if (!bpm.isWalEnforced() || bpm.getWalController() != txRuntime.manager().getLogManager()) {
            throw new IllegalStateException("TableHeap TxRuntime and BufferPoolManager must share one WAL");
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
        if (unusable || (txRuntime != null && txRuntime.manager().isFailStop())) {
            throw new IllegalStateException(
                    "TableHeap is in an inconsistent fail-stop state after a failed update rollback"
            );
        }
    }

    record PageScanResult(List<TableRecord> records, int nextPageId) {
    }
}
