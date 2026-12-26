package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import com.minidb.tx.AllocationResult;
import com.minidb.tx.CommitReconciler;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.PageEdit;
import com.minidb.tx.RollbackReconciler;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxPageMutator;
import com.minidb.tx.TxRuntime;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Persistent disk-backed B+Tree index over 4096-byte {@link LeafPage} and {@link InternalPage}
 * nodes stored in {@link BufferPoolManager}.
 *
 * <p><strong>Concurrency & pinning:</strong> Uses a per-tree {@link ReentrantReadWriteLock}
 * ({@code readLock} for searches/range scans, {@code writeLock} for inserts/deletes).
 * At most one {@link Page} frame is pinned at any instant, allowing trees taller than the
 * buffer pool (including {@code poolSize == 1}).
 */
public final class BPlusTree implements AutoCloseable {

    @FunctionalInterface
    public interface RootChangeListener {
        void onRootChanged(int newRootPageId) throws IOException;
    }

    private enum EventKind {
        ALLOCATE,
        RETIRE
    }

    private record OwnershipEvent(EventKind kind, int pageId, long walLSN) {
    }

    private final BufferPoolManager bpm;
    private final DataType keyType;
    private final PageOwnership pageOwnership;
    private final ReentrantReadWriteLock treeLock = new ReentrantReadWriteLock();
    private final RootChangeListener rootChangeListener;
    private final Set<Integer> livePages = new HashSet<>();
    private final TxRuntime txRuntime;
    private final LockResource lockResource;
    private final DirectTxPolicy txPolicy;
    private final List<OwnershipEvent> ownershipJournal = new ArrayList<>();
    private final RollbackReconciler registeredRollbackReconciler;
    private final CommitReconciler registeredCommitReconciler;

    private final int rootPageId;
    private long activeTxnId = -1L;
    private boolean closed = false;
    private boolean unusable = false;

    private BPlusTree(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            boolean registerReconciler
    ) {
        this.bpm = bpm;
        this.keyType = keyType;
        this.rootPageId = rootPageId;
        this.pageOwnership = pageOwnership;
        this.rootChangeListener = rootChangeListener;
        this.txRuntime = txRuntime;
        this.lockResource = lockResource;
        this.txPolicy = txPolicy;
        if (txRuntime != null && registerReconciler) {
            this.registeredRollbackReconciler = new RollbackReconciler() {
                @Override
                public void reconcileAfterRollback(Transaction tx, boolean fullRollback) throws IOException {
                    BPlusTree.this.reconcileAfterRollback(tx, fullRollback);
                }

                @Override
                public void reconcileAfterRollback(Transaction tx, boolean fullRollback, long targetLSN)
                        throws IOException {
                    BPlusTree.this.reconcileAfterRollback(tx, fullRollback, targetLSN);
                }
            };
            this.registeredCommitReconciler = this::reconcileAfterCommit;
            txRuntime.manager().addRollbackReconciler(this.registeredRollbackReconciler);
            txRuntime.manager().addCommitReconciler(this.registeredCommitReconciler);
        } else {
            this.registeredRollbackReconciler = null;
            this.registeredCommitReconciler = null;
        }
    }

    public static BPlusTree create(
            BufferPoolManager bpm,
            DataType keyType,
            PageOwnership pageOwnership
    ) throws IOException {
        return create(bpm, keyType, pageOwnership, newRoot -> { });
    }

    public static BPlusTree create(
            BufferPoolManager bpm,
            DataType keyType,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener
    ) throws IOException {
        return create(bpm, keyType, pageOwnership, rootChangeListener, null, null, DirectTxPolicy.NONE, false);
    }

    public static BPlusTree create(
            BufferPoolManager bpm,
            DataType keyType,
            PageOwnership pageOwnership,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) throws IOException {
        return create(bpm, keyType, pageOwnership, newRoot -> { }, txRuntime, lockResource, txPolicy, true);
    }

    static BPlusTree create(
            BufferPoolManager bpm,
            DataType keyType,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            boolean registerReconciler
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(keyType, "keyType must not be null");
        Objects.requireNonNull(pageOwnership, "pageOwnership must not be null");
        Objects.requireNonNull(rootChangeListener, "rootChangeListener must not be null");
        validateTxConfig(bpm, txRuntime, lockResource, txPolicy);

        if (txRuntime == null) {
            Page rootPage = bpm.newPage();
            int rootId = rootPage.getPageId();
            boolean claimed = false;
            try {
                pageOwnership.claimPage(rootId);
                claimed = true;
                rootPage.lockWrite();
                try {
                    LeafPage.init(rootPage, keyType, Constants.INVALID_PAGE_ID);
                } finally {
                    rootPage.unlockWrite();
                }
                BPlusTree tree = new BPlusTree(
                        bpm, keyType, rootId, pageOwnership, rootChangeListener,
                        null, null, DirectTxPolicy.NONE, false
                );
                tree.livePages.add(rootId);
                return tree;
            } catch (RuntimeException | Error ex) {
                if (claimed) {
                    pageOwnership.releasePage(rootId);
                }
                throw ex;
            } finally {
                bpm.unpinPage(rootId, false);
            }
        }

        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        int[] allocatedRootId = {Constants.INVALID_PAGE_ID};
        boolean[] claimed = {false};
        BPlusTree tree = null;
        try {
            if (txManager.getLockManager().getHeldMode(tx.getId(), lockResource).orElse(null) != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, lockResource);
            }
            AllocationResult<Void> alloc = txRuntime.mutator().allocate(tx, lockResource, scratch -> {
                LeafPage.init(scratch, keyType, Constants.INVALID_PAGE_ID);
                return null;
            });
            allocatedRootId[0] = alloc.pageId();
            pageOwnership.claimPage(allocatedRootId[0]);
            claimed[0] = true;

            tree = new BPlusTree(
                    bpm, keyType, allocatedRootId[0], pageOwnership, rootChangeListener,
                    txRuntime, lockResource, txPolicy, registerReconciler
            );
            tree.treeLock.writeLock().lock();
            try {
                tree.livePages.add(allocatedRootId[0]);
                tree.activeTxnId = tx.getId().value();
                tree.ownershipJournal.add(new OwnershipEvent(EventKind.ALLOCATE, allocatedRootId[0], alloc.allocLSN()));
            } finally {
                tree.treeLock.writeLock().unlock();
            }

            if (ownedTx) {
                txManager.commit(tx);
            }
            return tree;
        } catch (IOException | RuntimeException | Error ex) {
            handleTxFailure(txManager, tx, ownedTx, savepoint, ex);
            boolean cleanRollback = !txManager.isFailStop()
                    && (ownedTx
                            ? tx.getState() == TransactionState.ABORTED
                            : (tx.getState() == TransactionState.ACTIVE && !txManager.isDeferredStatementRollback()));
            if (cleanRollback) {
                if (tree != null && !registerReconciler) {
                    try {
                        tree.reconcileAfterRollback(tx, ownedTx, savepoint);
                    } catch (Throwable rbEx) {
                        ex.addSuppressed(rbEx);
                    }
                } else if (tree == null && claimed[0]) {
                    try {
                        if (readPageMagic(bpm, allocatedRootId[0]) != 0) {
                            ex.addSuppressed(new IllegalStateException(
                                    "Rolled-back B+Tree root page " + allocatedRootId[0]
                                            + " is still initialized on disk"
                            ));
                        } else {
                            pageOwnership.releasePage(allocatedRootId[0]);
                        }
                    } catch (Throwable cleanupEx) {
                        ex.addSuppressed(cleanupEx);
                    }
                }
            }
            if (tree != null) {
                if (ownedTx) {
                    tree.closeSilentlyOnAbort(ex);
                } else if (txManager.isFailStop()) {
                    tree.markUnusable();
                }
            }
            throw ex;
        }
    }

    public static BPlusTree open(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership
    ) throws IOException {
        return open(bpm, keyType, rootPageId, pageOwnership, newRoot -> { });
    }

    public static BPlusTree open(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener
    ) throws IOException {
        return open(bpm, keyType, rootPageId, pageOwnership, rootChangeListener, null, null, DirectTxPolicy.NONE, false);
    }

    public static BPlusTree open(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy
    ) throws IOException {
        return open(bpm, keyType, rootPageId, pageOwnership, newRoot -> { },
                txRuntime, lockResource, txPolicy, true);
    }

    static BPlusTree open(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            boolean registerReconciler
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(keyType, "keyType must not be null");
        Objects.requireNonNull(pageOwnership, "pageOwnership must not be null");
        Objects.requireNonNull(rootChangeListener, "rootChangeListener must not be null");
        validateTxConfig(bpm, txRuntime, lockResource, txPolicy);
        if (rootPageId < 0) {
            throw new IllegalArgumentException("rootPageId must be >= 0, got " + rootPageId);
        }

        BPlusTree tree = new BPlusTree(
                bpm, keyType, rootPageId, pageOwnership, rootChangeListener,
                txRuntime, lockResource, txPolicy, false
        );
        tree.validateAndClaimTree();
        if (txRuntime != null && registerReconciler) {
            return new BPlusTree(
                    bpm, keyType, rootPageId, pageOwnership, rootChangeListener,
                    txRuntime, lockResource, txPolicy, tree.livePages, true
            );
        }
        return tree;
    }

    private BPlusTree(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener,
            TxRuntime txRuntime,
            LockResource lockResource,
            DirectTxPolicy txPolicy,
            Set<Integer> initialLivePages,
            boolean registerReconciler
    ) {
        this(bpm, keyType, rootPageId, pageOwnership, rootChangeListener,
                txRuntime, lockResource, txPolicy, registerReconciler);
        this.livePages.addAll(initialLivePages);
    }

    public DataType getKeyType() {
        return keyType;
    }

    public TxRuntime getTxRuntime() {
        return txRuntime;
    }

    public int getRootPageId() {
        treeLock.readLock().lock();
        try {
            ensureOperational();
            return rootPageId;
        } finally {
            treeLock.readLock().unlock();
        }
    }

    public boolean isClosed() {
        treeLock.readLock().lock();
        try {
            return closed;
        } finally {
            treeLock.readLock().unlock();
        }
    }

    public boolean isUnusable() {
        treeLock.readLock().lock();
        try {
            return unusable || (txRuntime != null && txRuntime.manager().isFailStop());
        } finally {
            treeLock.readLock().unlock();
        }
    }

    public void markUnusable() {
        treeLock.writeLock().lock();
        try {
            this.unusable = true;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    /**
     * Closes this standalone handle and unregisters its transaction callbacks. Refuses closure while
     * an active transaction owns uncommitted or savepoint-active state on this tree.
     */
    @Override
    public void close() {
        treeLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            if (activeTxnId != -1L) {
                throw new IllegalStateException(
                        "Cannot close BPlusTree while transaction " + activeTxnId + " is still active"
                );
            }
            closed = true;
        } finally {
            treeLock.writeLock().unlock();
        }
        unregisterCallbacks();
    }

    void closeOnFailStop() {
        if (txRuntime == null || !txRuntime.manager().isFailStop()) {
            throw new IllegalStateException("closeOnFailStop requires a fail-stopped TransactionManager");
        }
        treeLock.writeLock().lock();
        try {
            this.unusable = true;
            this.closed = true;
        } finally {
            treeLock.writeLock().unlock();
        }
        unregisterCallbacks();
    }

    /**
     * Returns all {@link RID}s matching {@code key} in ascending RID order.
     */
    public List<RID> search(IndexKey key) throws IOException {
        Objects.requireNonNull(key, "key must not be null");
        validateKeyType(key);
        return rangeScan(IndexRange.equalTo(key));
    }

    /**
     * Performs a key-only range scan without synthetic RID bounds, returning all matching {@link RID}s.
     */
    public List<RID> rangeScan(IndexRange range) throws IOException {
        Objects.requireNonNull(range, "range must not be null");
        if (range.lowKey() != null) {
            validateKeyType(range.lowKey());
        }
        if (range.highKey() != null) {
            validateKeyType(range.highKey());
        }

        if (txRuntime == null) {
            treeLock.readLock().lock();
            try {
                ensureOperational();
                return rangeScanLocked(range);
            } finally {
                treeLock.readLock().unlock();
            }
        }
        return runInTx(LockMode.SHARED, () -> rangeScanLocked(range));
    }

    private List<RID> rangeScanLocked(IndexRange range) throws IOException {
        if (range.isStaticallyEmpty()) {
            return List.of();
        }

        List<RID> results = new ArrayList<>();
        int leafId = range.lowKey() == null
                ? findLeftmostLeaf()
                : findLeafForKeyBound(range.lowKey(), range.lowInclusive());

        int currentLeafId = leafId;
        Set<Integer> visitedLeaves = new HashSet<>();
        boolean firstLeaf = true;

        while (currentLeafId != Constants.INVALID_PAGE_ID) {
            if (!visitedLeaves.add(currentLeafId)) {
                throw new IllegalStateException("Cycle detected in B+Tree leaf links at page " + currentLeafId);
            }

            List<IndexEntry> entries;
            int nextLeafId;
            Page page = bpm.fetchPage(currentLeafId);
            try {
                page.lockRead();
                try {
                    LeafPage leaf = LeafPage.open(page, keyType);
                    entries = leaf.getAllEntries();
                    nextLeafId = leaf.getNextPageId();
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currentLeafId, false);
            }

            int startIdx = 0;
            if (firstLeaf && range.lowKey() != null) {
                startIdx = findFirstIndexInList(entries, range.lowKey(), range.lowInclusive());
            }
            firstLeaf = false;

            for (int i = startIdx; i < entries.size(); i++) {
                IndexEntry entry = entries.get(i);
                if (range.highKey() != null) {
                    int cmp = entry.key().compareTo(range.highKey());
                    boolean exceeds = range.highInclusive() ? cmp > 0 : cmp >= 0;
                    if (exceeds) {
                        return results;
                    }
                }
                results.add(entry.rid());
            }
            currentLeafId = nextLeafId;
        }
        return results;
    }

    /**
     * Scans all {@link IndexEntry} records in sorted order across all leaves (used for verification).
     */
    public List<IndexEntry> scanAllEntries() throws IOException {
        treeLock.readLock().lock();
        try {
            ensureOperational();
            List<IndexEntry> results = new ArrayList<>();
            int currentLeafId = findLeftmostLeaf();
            Set<Integer> visited = new HashSet<>();
            while (currentLeafId != Constants.INVALID_PAGE_ID) {
                if (!visited.add(currentLeafId)) {
                    throw new IllegalStateException("Cycle detected in B+Tree leaf links at page " + currentLeafId);
                }
                int nextLeafId;
                Page page = bpm.fetchPage(currentLeafId);
                try {
                    page.lockRead();
                    try {
                        LeafPage leaf = LeafPage.open(page, keyType);
                        results.addAll(leaf.getAllEntries());
                        nextLeafId = leaf.getNextPageId();
                    } finally {
                        page.unlockRead();
                    }
                } finally {
                    bpm.unpinPage(currentLeafId, false);
                }
                currentLeafId = nextLeafId;
            }
            return results;
        } finally {
            treeLock.readLock().unlock();
        }
    }

    /**
     * Inserts {@code (key, rid)} into the B+Tree, splitting leaf/internal nodes and growing the root as needed.
     */
    public void insert(IndexKey key, RID rid) throws IOException {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rid, "rid must not be null");
        validateKeyType(key);

        IndexEntry entry = new IndexEntry(key, rid);
        if (txRuntime == null) {
            treeLock.writeLock().lock();
            try {
                ensureOperational();
                insertLocked(entry);
            } finally {
                treeLock.writeLock().unlock();
            }
            return;
        }

        runInExclusiveTx(() -> {
            insertLocked(entry);
            return null;
        });
    }

    private void insertLocked(IndexEntry entry) throws IOException {
        int leafPageId = findLeafForEntry(entry);

        LeafInsertAttempt attempt = mutatePage(leafPageId, scratch -> {
            LeafPage leaf = LeafPage.open(scratch, keyType);
            if (leaf.insertEntry(entry)) {
                return new LeafInsertAttempt(true, null, Constants.INVALID_PAGE_ID,
                        Constants.INVALID_PAGE_ID, Constants.INVALID_PAGE_ID);
            }
            return new LeafInsertAttempt(
                    false,
                    leaf.getAllEntries(),
                    leaf.getParentPageId(),
                    leaf.getPrevPageId(),
                    leaf.getNextPageId()
            );
        });

        if (attempt.inserted()) {
            return;
        }

        splitLeafAndInsert(
                leafPageId,
                attempt.existingEntries(),
                attempt.parentId(),
                attempt.prevId(),
                attempt.nextId(),
                entry
        );
    }

    /**
     * Deletes exact {@code (key, rid)} from the B+Tree, rebalancing, propagating minimum key changes,
     * and contracting the root if needed.
     */
    public boolean delete(IndexKey key, RID rid) throws IOException {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rid, "rid must not be null");
        validateKeyType(key);

        IndexEntry target = new IndexEntry(key, rid);
        if (txRuntime == null) {
            treeLock.writeLock().lock();
            try {
                ensureOperational();
                return deleteLocked(target);
            } finally {
                treeLock.writeLock().unlock();
            }
        }

        return runInExclusiveTx(() -> deleteLocked(target));
    }

    private boolean deleteLocked(IndexEntry target) throws IOException {
        int leafPageId = findLeafForEntry(target);

        LeafDeleteAttempt attempt = mutatePage(leafPageId, scratch -> {
            LeafPage leaf = LeafPage.open(scratch, keyType);
            int idx = leaf.findEntryIndex(target);
            if (idx < 0) {
                return new LeafDeleteAttempt(false, false, Constants.INVALID_PAGE_ID, 0, 0);
            }
            boolean firstEntryChanged = (idx == 0);
            boolean deleted = leaf.deleteEntry(target);
            int parentId = leaf.getParentPageId();
            int entryCountAfter = leaf.getEntryCount();
            int usedBytesAfter = leaf.compactAndGetUsedBytes();
            return new LeafDeleteAttempt(deleted, firstEntryChanged, parentId, entryCountAfter, usedBytesAfter);
        });

        if (!attempt.deleted()) {
            return false;
        }
        if (attempt.parentId() == Constants.INVALID_PAGE_ID) {
            return true;
        }

        if (attempt.entryCountAfter() == 0 || attempt.usedBytesAfter() < LeafPage.PREFERRED_MIN_BYTES) {
            rebalanceLeaf(leafPageId, attempt.firstEntryChanged());
        } else if (attempt.firstEntryChanged()) {
            propagateSubtreeMinimumChange(leafPageId);
        }
        return true;
    }

    /**
     * Validates structural, parent-pointer, sibling-link, and routing invariants across the entire tree.
     */
    public void validateStructure() throws IOException {
        treeLock.readLock().lock();
        try {
            ensureOperational();
            Set<Integer> visited = new HashSet<>();
            List<Integer> leafOrder = new ArrayList<>();
            validateSubtree(rootPageId, Constants.INVALID_PAGE_ID, null, null, visited, leafOrder);

            for (int i = 0; i < leafOrder.size(); i++) {
                int leafId = leafOrder.get(i);
                int expectedPrev = i == 0 ? Constants.INVALID_PAGE_ID : leafOrder.get(i - 1);
                int expectedNext = i == leafOrder.size() - 1 ? Constants.INVALID_PAGE_ID : leafOrder.get(i + 1);
                Page page = bpm.fetchPage(leafId);
                try {
                    page.lockRead();
                    try {
                        LeafPage leaf = LeafPage.open(page, keyType);
                        if (leaf.getPrevPageId() != expectedPrev || leaf.getNextPageId() != expectedNext) {
                            throw new IllegalStateException(
                                    "Corrupted LeafPage sibling links on page " + leafId
                            );
                        }
                    } finally {
                        page.unlockRead();
                    }
                } finally {
                    bpm.unpinPage(leafId, false);
                }
            }
        } finally {
            treeLock.readLock().unlock();
        }
    }

    private void validateAndClaimTree() throws IOException {
        Set<Integer> visited = new HashSet<>();
        List<Integer> leafOrder = new ArrayList<>();
        validateSubtreeAndClaim(rootPageId, Constants.INVALID_PAGE_ID, null, null, visited, leafOrder);

        for (int i = 0; i < leafOrder.size(); i++) {
            int leafId = leafOrder.get(i);
            int expectedPrev = i == 0 ? Constants.INVALID_PAGE_ID : leafOrder.get(i - 1);
            int expectedNext = i == leafOrder.size() - 1 ? Constants.INVALID_PAGE_ID : leafOrder.get(i + 1);
            Page page = bpm.fetchPage(leafId);
            try {
                page.lockRead();
                try {
                    LeafPage leaf = LeafPage.open(page, keyType);
                    if (leaf.getPrevPageId() != expectedPrev || leaf.getNextPageId() != expectedNext) {
                        throw new IllegalStateException("Corrupted LeafPage sibling links on page " + leafId);
                    }
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(leafId, false);
            }
        }
    }

    private IndexEntry validateSubtree(
            int pageId,
            int expectedParent,
            IndexEntry lowerBoundInclusive,
            IndexEntry upperBoundExclusive,
            Set<Integer> visited,
            List<Integer> leafOrder
    ) throws IOException {
        return validateNode(pageId, expectedParent, lowerBoundInclusive, upperBoundExclusive, visited, leafOrder, false);
    }

    private IndexEntry validateSubtreeAndClaim(
            int pageId,
            int expectedParent,
            IndexEntry lowerBoundInclusive,
            IndexEntry upperBoundExclusive,
            Set<Integer> visited,
            List<Integer> leafOrder
    ) throws IOException {
        return validateNode(pageId, expectedParent, lowerBoundInclusive, upperBoundExclusive, visited, leafOrder, true);
    }

    private IndexEntry validateNode(
            int pageId,
            int expectedParent,
            IndexEntry lowerBoundInclusive,
            IndexEntry upperBoundExclusive,
            Set<Integer> visited,
            List<Integer> leafOrder,
            boolean claimOwnership
    ) throws IOException {
        if (pageId < 0) {
            throw new IllegalStateException("Invalid B+Tree node pageId=" + pageId);
        }
        if (!visited.add(pageId)) {
            throw new IllegalStateException("Cycle detected in B+Tree at page " + pageId);
        }
        if (claimOwnership) {
            pageOwnership.claimPage(pageId);
            livePages.add(pageId);
        }

        byte pageType;
        int leftmost = -1;
        List<InternalPage.InternalEntry> internalEntries = null;
        List<IndexEntry> leafEntries = null;

        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                pageType = BPlusTreePage.readPageType(page, keyType);
                if (pageType == BPlusTreePage.PAGE_TYPE_LEAF) {
                    LeafPage leaf = LeafPage.open(page, keyType);
                    if (leaf.getParentPageId() != expectedParent) {
                        throw new IllegalStateException("Corrupted LeafPage parent on page " + pageId);
                    }
                    leafEntries = leaf.getAllEntries();
                    if (expectedParent != Constants.INVALID_PAGE_ID && leafEntries.isEmpty()) {
                        throw new IllegalStateException("Non-root LeafPage " + pageId + " is empty");
                    }
                } else {
                    InternalPage internal = InternalPage.open(page, keyType);
                    if (internal.getParentPageId() != expectedParent) {
                        throw new IllegalStateException("Corrupted InternalPage parent on page " + pageId);
                    }
                    internalEntries = internal.getAllEntries();
                    if (internalEntries.isEmpty()) {
                        throw new IllegalStateException("InternalPage " + pageId + " has 0 separators");
                    }
                    leftmost = internal.getLeftmostChildPageId();
                }
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }

        if (pageType == BPlusTreePage.PAGE_TYPE_LEAF) {
            leafOrder.add(pageId);
            if (leafEntries.isEmpty()) {
                return null;
            }
            if (lowerBoundInclusive != null && leafEntries.getFirst().compareTo(lowerBoundInclusive) < 0) {
                throw new IllegalStateException("LeafPage " + pageId + " violates lower routing bound");
            }
            if (upperBoundExclusive != null && leafEntries.getLast().compareTo(upperBoundExclusive) >= 0) {
                throw new IllegalStateException("LeafPage " + pageId + " violates upper routing bound");
            }
            return leafEntries.getFirst();
        }

        IndexEntry minInSubtree = validateNode(
                leftmost,
                pageId,
                lowerBoundInclusive,
                internalEntries.getFirst().separator(),
                visited,
                leafOrder,
                claimOwnership
        );

        for (int i = 0; i < internalEntries.size(); i++) {
            InternalPage.InternalEntry entry = internalEntries.get(i);
            IndexEntry nextUpper = (i + 1 < internalEntries.size())
                    ? internalEntries.get(i + 1).separator()
                    : upperBoundExclusive;
            IndexEntry childMin = validateNode(
                    entry.rightChildPageId(),
                    pageId,
                    entry.separator(),
                    nextUpper,
                    visited,
                    leafOrder,
                    claimOwnership
            );
            if (childMin == null || childMin.compareTo(entry.separator()) != 0) {
                throw new IllegalStateException(
                        "InternalPage " + pageId + " separator mismatch at index " + i
                );
            }
        }
        return minInSubtree;
    }

    private int findLeftmostLeaf() throws IOException {
        int currentId = rootPageId;
        while (true) {
            int nextChild = Constants.INVALID_PAGE_ID;
            Page page = bpm.fetchPage(currentId);
            try {
                page.lockRead();
                try {
                    byte type = BPlusTreePage.readPageType(page, keyType);
                    if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                        LeafPage.open(page, keyType);
                        return currentId;
                    }
                    InternalPage internal = InternalPage.open(page, keyType);
                    nextChild = internal.getLeftmostChildPageId();
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currentId, false);
            }
            currentId = nextChild;
        }
    }

    private int findLeafForEntry(IndexEntry target) throws IOException {
        int currentId = rootPageId;
        while (true) {
            int nextChild;
            Page page = bpm.fetchPage(currentId);
            try {
                page.lockRead();
                try {
                    byte type = BPlusTreePage.readPageType(page, keyType);
                    if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                        LeafPage.open(page, keyType);
                        return currentId;
                    }
                    InternalPage internal = InternalPage.open(page, keyType);
                    nextChild = internal.lookupChild(target);
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currentId, false);
            }
            currentId = nextChild;
        }
    }

    private int findLeafForKeyBound(IndexKey key, boolean inclusive) throws IOException {
        int currentId = rootPageId;
        while (true) {
            int nextChild;
            Page page = bpm.fetchPage(currentId);
            try {
                page.lockRead();
                try {
                    byte type = BPlusTreePage.readPageType(page, keyType);
                    if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                        LeafPage.open(page, keyType);
                        return currentId;
                    }
                    InternalPage internal = InternalPage.open(page, keyType);
                    nextChild = internal.lookupChildForKeyLowerBound(key, inclusive);
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currentId, false);
            }
            currentId = nextChild;
        }
    }

    private void splitLeafAndInsert(
            int leftLeafId,
            List<IndexEntry> existingEntries,
            int parentId,
            int leftPrevId,
            int oldNextId,
            IndexEntry newEntry
    ) throws IOException {
        List<IndexEntry> combined = new ArrayList<>(existingEntries.size() + 1);
        int insertPos = 0;
        while (insertPos < existingEntries.size() && existingEntries.get(insertPos).compareTo(newEntry) < 0) {
            insertPos++;
        }
        combined.addAll(existingEntries.subList(0, insertPos));
        combined.add(newEntry);
        combined.addAll(existingEntries.subList(insertPos, existingEntries.size()));

        int splitIdx = chooseLeafSplitIndex(combined);
        List<IndexEntry> leftEntries = new ArrayList<>(combined.subList(0, splitIdx));
        List<IndexEntry> rightEntries = new ArrayList<>(combined.subList(splitIdx, combined.size()));

        if (parentId == Constants.INVALID_PAGE_ID) {
            // Static logical root: keep rootPageId fixed and push split leaves down as its children.
            int leftChildId = allocNewPage(scratch -> {
                LeafPage.init(scratch, keyType, leftLeafId)
                        .rewrite(leftEntries, leftLeafId, Constants.INVALID_PAGE_ID, Constants.INVALID_PAGE_ID);
                return null;
            });
            int rightChildId = allocNewPage(scratch -> {
                LeafPage.init(scratch, keyType, leftLeafId)
                        .rewrite(rightEntries, leftLeafId, leftChildId, Constants.INVALID_PAGE_ID);
                return null;
            });
            mutatePage(leftChildId, scratch -> {
                LeafPage.open(scratch, keyType).setNextPageId(rightChildId);
                return null;
            });
            mutatePage(leftLeafId, scratch -> {
                InternalPage newRoot = InternalPage.init(scratch, keyType, Constants.INVALID_PAGE_ID, leftChildId);
                if (!newRoot.insertEntry(new InternalPage.InternalEntry(rightEntries.getFirst(), rightChildId))) {
                    throw new IllegalStateException("Fresh internal root rejected single separator");
                }
                return null;
            });
            return;
        }

        int rightLeafId = allocNewPage(scratch -> {
            LeafPage.init(scratch, keyType, parentId)
                    .rewrite(rightEntries, parentId, leftLeafId, oldNextId);
            return null;
        });

        rewriteLeaf(leftLeafId, leftEntries, parentId, leftPrevId, rightLeafId);

        if (oldNextId != Constants.INVALID_PAGE_ID) {
            mutatePage(oldNextId, scratch -> {
                LeafPage.open(scratch, keyType).setPrevPageId(rightLeafId);
                return null;
            });
        }

        insertIntoParent(parentId, leftLeafId, rightEntries.getFirst(), rightLeafId);
    }

    private void insertIntoParent(
            int parentId,
            int leftChildId,
            IndexEntry separator,
            int rightChildId
    ) throws IOException {
        InternalPage.InternalEntry newInternalEntry = new InternalPage.InternalEntry(separator, rightChildId);
        InternalInsertAttempt attempt = mutatePage(parentId, scratch -> {
            InternalPage parent = InternalPage.open(scratch, keyType);
            if (parent.insertEntry(newInternalEntry)) {
                return new InternalInsertAttempt(true, -1, null, Constants.INVALID_PAGE_ID);
            }
            return new InternalInsertAttempt(
                    false,
                    parent.getLeftmostChildPageId(),
                    parent.getAllEntries(),
                    parent.getParentPageId()
            );
        });

        if (attempt.inserted()) {
            return;
        }

        List<InternalPage.InternalEntry> existing = attempt.existingEntries();
        List<InternalPage.InternalEntry> combined = new ArrayList<>(existing.size() + 1);
        int insertPos = 0;
        while (insertPos < existing.size() && existing.get(insertPos).separator().compareTo(separator) < 0) {
            insertPos++;
        }
        combined.addAll(existing.subList(0, insertPos));
        combined.add(newInternalEntry);
        combined.addAll(existing.subList(insertPos, existing.size()));

        splitInternalEntries(parentId, attempt.grandParentId(), attempt.leftmostChild(), combined);
    }

    private void splitInternalEntries(
            int leftInternalId,
            int grandParentId,
            int leftmostChild,
            List<InternalPage.InternalEntry> combined
    ) throws IOException {
        int splitIdx = chooseInternalSplitIndex(combined);
        List<InternalPage.InternalEntry> leftEntries = new ArrayList<>(combined.subList(0, splitIdx));
        InternalPage.InternalEntry middle = combined.get(splitIdx);
        IndexEntry promotedSeparator = middle.separator();
        int rightLeftmostChild = middle.rightChildPageId();
        List<InternalPage.InternalEntry> rightEntries = new ArrayList<>(combined.subList(splitIdx + 1, combined.size()));

        if (grandParentId == Constants.INVALID_PAGE_ID) {
            // Static logical root: keep rootPageId fixed and push two child internal pages beneath it.
            int leftChildInternalId = allocNewPage(scratch -> {
                InternalPage.init(scratch, keyType, leftInternalId, leftmostChild)
                        .rewrite(leftmostChild, leftEntries, leftInternalId);
                return null;
            });
            int rightChildInternalId = allocNewPage(scratch -> {
                InternalPage.init(scratch, keyType, leftInternalId, rightLeftmostChild)
                        .rewrite(rightLeftmostChild, rightEntries, leftInternalId);
                return null;
            });

            setParentPageId(leftmostChild, leftChildInternalId);
            for (InternalPage.InternalEntry moved : leftEntries) {
                setParentPageId(moved.rightChildPageId(), leftChildInternalId);
            }
            setParentPageId(rightLeftmostChild, rightChildInternalId);
            for (InternalPage.InternalEntry moved : rightEntries) {
                setParentPageId(moved.rightChildPageId(), rightChildInternalId);
            }

            mutatePage(leftInternalId, scratch -> {
                InternalPage newRoot = InternalPage.init(
                        scratch, keyType, Constants.INVALID_PAGE_ID, leftChildInternalId);
                if (!newRoot.insertEntry(new InternalPage.InternalEntry(promotedSeparator, rightChildInternalId))) {
                    throw new IllegalStateException("Fresh internal root rejected single separator");
                }
                return null;
            });
            return;
        }

        int rightInternalId = allocNewPage(scratch -> {
            InternalPage.init(scratch, keyType, grandParentId, rightLeftmostChild)
                    .rewrite(rightLeftmostChild, rightEntries, grandParentId);
            return null;
        });

        rewriteInternal(leftInternalId, leftmostChild, leftEntries, grandParentId);

        // Update parentPageId for every child moved to the new right internal node.
        setParentPageId(rightLeftmostChild, rightInternalId);
        for (InternalPage.InternalEntry moved : rightEntries) {
            setParentPageId(moved.rightChildPageId(), rightInternalId);
        }

        insertIntoParent(grandParentId, leftInternalId, promotedSeparator, rightInternalId);
    }

    private void rebalanceLeaf(int leafPageId, boolean firstEntryChanged) throws IOException {
        List<IndexEntry> entries;
        int parentId;
        int prevId;
        int nextId;

        Page leafPage = bpm.fetchPage(leafPageId);
        try {
            leafPage.lockRead();
            try {
                LeafPage leaf = LeafPage.open(leafPage, keyType);
                entries = leaf.getAllEntries();
                parentId = leaf.getParentPageId();
                prevId = leaf.getPrevPageId();
                nextId = leaf.getNextPageId();
            } finally {
                leafPage.unlockRead();
            }
        } finally {
            bpm.unpinPage(leafPageId, false);
        }

        if (parentId == Constants.INVALID_PAGE_ID) {
            return;
        }

        ParentContext parentCtx = readParentContext(parentId, leafPageId);

        // 1. Try redistribution from left sibling.
        if (parentCtx.leftSiblingId() != Constants.INVALID_PAGE_ID) {
            LeafSnapshot leftSnap = readLeafSnapshot(parentCtx.leftSiblingId());
            if (tryBorrowFromLeftLeaf(leafPageId, entries, parentId, prevId, nextId, parentCtx, leftSnap)) {
                return;
            }
        }

        // 2. Try redistribution from right sibling.
        if (parentCtx.rightSiblingId() != Constants.INVALID_PAGE_ID) {
            LeafSnapshot rightSnap = readLeafSnapshot(parentCtx.rightSiblingId());
            if (tryBorrowFromRightLeaf(leafPageId, entries, parentId, prevId, nextId, parentCtx, rightSnap, firstEntryChanged)) {
                return;
            }
        }

        // 3. Try merging into left sibling, or merging right sibling into this leaf.
        if (parentCtx.leftSiblingId() != Constants.INVALID_PAGE_ID) {
            LeafSnapshot leftSnap = readLeafSnapshot(parentCtx.leftSiblingId());
            List<IndexEntry> merged = new ArrayList<>(leftSnap.entries().size() + entries.size());
            merged.addAll(leftSnap.entries());
            merged.addAll(entries);
            if (LeafPage.totalBytesFor(merged) <= LeafPage.PAYLOAD_BUDGET) {
                mergeLeaves(leftSnap.pageId(), merged, leftSnap.prevId(), leafPageId, nextId, parentId, parentCtx.childIdx() - 1, false);
                return;
            }
        }

        if (parentCtx.rightSiblingId() != Constants.INVALID_PAGE_ID) {
            LeafSnapshot rightSnap = readLeafSnapshot(parentCtx.rightSiblingId());
            List<IndexEntry> merged = new ArrayList<>(entries.size() + rightSnap.entries().size());
            merged.addAll(entries);
            merged.addAll(rightSnap.entries());
            if (LeafPage.totalBytesFor(merged) <= LeafPage.PAYLOAD_BUDGET) {
                boolean wasEmpty = entries.isEmpty();
                mergeLeaves(
                        leafPageId,
                        merged,
                        prevId,
                        rightSnap.pageId(),
                        rightSnap.nextId(),
                        parentId,
                        parentCtx.childIdx(),
                        wasEmpty || firstEntryChanged
                );
                return;
            }
        }

        // 4. Non-empty opportunistic underflow where neither borrow nor merge applies: keep valid structure.
        if (entries.isEmpty()) {
            throw new IllegalStateException("Failed to rebalance empty non-root LeafPage " + leafPageId);
        }
        if (firstEntryChanged) {
            propagateSubtreeMinimumChange(leafPageId);
        }
    }

    private boolean tryBorrowFromLeftLeaf(
            int leafPageId,
            List<IndexEntry> targetEntries,
            int parentId,
            int targetPrevId,
            int targetNextId,
            ParentContext parentCtx,
            LeafSnapshot leftSnap
    ) throws IOException {
        boolean wasEmpty = targetEntries.isEmpty();
        List<IndexEntry> donorAfter = new ArrayList<>(leftSnap.entries());
        List<IndexEntry> targetAfter = new ArrayList<>(targetEntries);
        int leftBytes = LeafPage.totalBytesFor(donorAfter);
        int targetBytes = LeafPage.totalBytesFor(targetAfter);
        int moved = 0;

        while (donorAfter.size() > 1 && targetBytes < LeafPage.PREFERRED_MIN_BYTES) {
            IndexEntry candidate = donorAfter.getLast();
            int entryCost = LeafPage.encodedByteSize(candidate) + BPlusTreePage.SLOT_SIZE;
            if (targetBytes + entryCost > LeafPage.PAYLOAD_BUDGET) {
                break;
            }
            if (!wasEmpty && leftBytes - entryCost < LeafPage.PREFERRED_MIN_BYTES) {
                break;
            }
            donorAfter.removeLast();
            targetAfter.addFirst(candidate);
            leftBytes -= entryCost;
            targetBytes += entryCost;
            moved++;
        }

        if (moved == 0) {
            return false;
        }
        if (!wasEmpty && targetBytes < LeafPage.PREFERRED_MIN_BYTES
                && leftBytes + targetBytes <= LeafPage.PAYLOAD_BUDGET) {
            return false;
        }

        rewriteLeaf(leftSnap.pageId(), donorAfter, leftSnap.parentId(), leftSnap.prevId(), leftSnap.nextId());
        rewriteLeaf(leafPageId, targetAfter, parentId, targetPrevId, targetNextId);
        replaceSeparator(parentId, parentCtx.childIdx() - 1, targetAfter.getFirst());
        return true;
    }

    private boolean tryBorrowFromRightLeaf(
            int leafPageId,
            List<IndexEntry> targetEntries,
            int parentId,
            int targetPrevId,
            int targetNextId,
            ParentContext parentCtx,
            LeafSnapshot rightSnap,
            boolean firstEntryChanged
    ) throws IOException {
        boolean wasEmpty = targetEntries.isEmpty();
        List<IndexEntry> donorAfter = new ArrayList<>(rightSnap.entries());
        List<IndexEntry> targetAfter = new ArrayList<>(targetEntries);
        int rightBytes = LeafPage.totalBytesFor(donorAfter);
        int targetBytes = LeafPage.totalBytesFor(targetAfter);
        int moved = 0;

        while (donorAfter.size() > 1 && targetBytes < LeafPage.PREFERRED_MIN_BYTES) {
            IndexEntry candidate = donorAfter.getFirst();
            int entryCost = LeafPage.encodedByteSize(candidate) + BPlusTreePage.SLOT_SIZE;
            if (targetBytes + entryCost > LeafPage.PAYLOAD_BUDGET) {
                break;
            }
            if (!wasEmpty && rightBytes - entryCost < LeafPage.PREFERRED_MIN_BYTES) {
                break;
            }
            donorAfter.removeFirst();
            targetAfter.addLast(candidate);
            rightBytes -= entryCost;
            targetBytes += entryCost;
            moved++;
        }

        if (moved == 0) {
            return false;
        }
        if (!wasEmpty && targetBytes < LeafPage.PREFERRED_MIN_BYTES
                && targetBytes + rightBytes <= LeafPage.PAYLOAD_BUDGET) {
            return false;
        }

        rewriteLeaf(leafPageId, targetAfter, parentId, targetPrevId, targetNextId);
        rewriteLeaf(rightSnap.pageId(), donorAfter, rightSnap.parentId(), rightSnap.prevId(), rightSnap.nextId());
        replaceSeparator(parentId, parentCtx.childIdx(), donorAfter.getFirst());
        if (wasEmpty || firstEntryChanged) {
            propagateSubtreeMinimumChange(leafPageId);
        }
        return true;
    }

    private void mergeLeaves(
            int keepId,
            List<IndexEntry> mergedEntries,
            int keepPrevId,
            int dropId,
            int dropNextId,
            int parentId,
            int sepIdxToDelete,
            boolean propagateMinChange
    ) throws IOException {
        rewriteLeaf(keepId, mergedEntries, parentId, keepPrevId, dropNextId);
        if (dropNextId != Constants.INVALID_PAGE_ID) {
            mutatePage(dropNextId, scratch -> {
                LeafPage.open(scratch, keyType).setPrevPageId(keepId);
                return null;
            });
        }
        retirePage(dropId);
        removeInternalSeparatorAndRebalance(parentId, sepIdxToDelete);
        if (propagateMinChange && !mergedEntries.isEmpty() && livePages.contains(keepId)) {
            propagateSubtreeMinimumChange(keepId);
        }
    }

    private void removeInternalSeparatorAndRebalance(int nodeId, int sepIdx) throws IOException {
        InternalDeleteOutcome outcome = mutatePage(nodeId, scratch -> {
            InternalPage internal = InternalPage.open(scratch, keyType);
            internal.deleteEntryAt(sepIdx);
            int parentId = internal.getParentPageId();
            int entryCount = internal.getEntryCount();
            int usedBytes = internal.compactAndGetUsedBytes();
            return new InternalDeleteOutcome(parentId, entryCount, usedBytes);
        });

        if (outcome.parentId() == Constants.INVALID_PAGE_ID) {
            if (outcome.entryCount() == 0) {
                int soleChildId = readInternalLeftmost(nodeId);
                byte childType = readPageType(soleChildId);
                if (childType == BPlusTreePage.PAGE_TYPE_LEAF) {
                    LeafSnapshot leafSnap = readLeafSnapshot(soleChildId);
                    mutatePage(nodeId, scratch -> {
                        LeafPage.init(scratch, keyType, Constants.INVALID_PAGE_ID)
                                .rewrite(leafSnap.entries(), Constants.INVALID_PAGE_ID,
                                        Constants.INVALID_PAGE_ID, Constants.INVALID_PAGE_ID);
                        return null;
                    });
                } else {
                    InternalSnapshot internalSnap = readInternalSnapshot(soleChildId);
                    setParentPageId(internalSnap.leftmostChild(), nodeId);
                    for (InternalPage.InternalEntry childEntry : internalSnap.entries()) {
                        setParentPageId(childEntry.rightChildPageId(), nodeId);
                    }
                    mutatePage(nodeId, scratch -> {
                        InternalPage.init(scratch, keyType, Constants.INVALID_PAGE_ID, internalSnap.leftmostChild())
                                .rewrite(internalSnap.leftmostChild(), internalSnap.entries(), Constants.INVALID_PAGE_ID);
                        return null;
                    });
                }
                retirePage(soleChildId);
            }
            return;
        }

        if (outcome.entryCount() == 0 || outcome.usedBytes() < InternalPage.PREFERRED_MIN_BYTES) {
            rebalanceInternal(nodeId);
        }
    }

    private void rebalanceInternal(int nodeId) throws IOException {
        InternalSnapshot nodeSnap = readInternalSnapshot(nodeId);
        if (nodeSnap.parentId() == Constants.INVALID_PAGE_ID) {
            return;
        }
        ParentContext parentCtx = readParentContext(nodeSnap.parentId(), nodeId);

        // 1. Try borrow from left internal sibling.
        if (parentCtx.leftSiblingId() != Constants.INVALID_PAGE_ID) {
            InternalSnapshot leftSnap = readInternalSnapshot(parentCtx.leftSiblingId());
            if (tryBorrowFromLeftInternal(nodeSnap, parentCtx, leftSnap)) {
                return;
            }
        }

        // 2. Try borrow from right internal sibling.
        if (parentCtx.rightSiblingId() != Constants.INVALID_PAGE_ID) {
            InternalSnapshot rightSnap = readInternalSnapshot(parentCtx.rightSiblingId());
            if (tryBorrowFromRightInternal(nodeSnap, parentCtx, rightSnap)) {
                return;
            }
        }

        // 3. Try merge into left internal sibling, or merge right into nodeId.
        if (parentCtx.leftSiblingId() != Constants.INVALID_PAGE_ID) {
            InternalSnapshot leftSnap = readInternalSnapshot(parentCtx.leftSiblingId());
            int sepIdx = parentCtx.childIdx() - 1;
            InternalPage.InternalEntry pulled = new InternalPage.InternalEntry(
                    parentCtx.entries().get(sepIdx).separator(),
                    nodeSnap.leftmostChild()
            );
            List<InternalPage.InternalEntry> merged = new ArrayList<>(leftSnap.entries().size() + 1 + nodeSnap.entries().size());
            merged.addAll(leftSnap.entries());
            merged.add(pulled);
            merged.addAll(nodeSnap.entries());
            if (InternalPage.totalBytesFor(merged) <= InternalPage.PAYLOAD_BUDGET) {
                mergeInternals(leftSnap, nodeSnap, merged, sepIdx);
                return;
            }
        }

        if (parentCtx.rightSiblingId() != Constants.INVALID_PAGE_ID) {
            InternalSnapshot rightSnap = readInternalSnapshot(parentCtx.rightSiblingId());
            int sepIdx = parentCtx.childIdx();
            InternalPage.InternalEntry pulled = new InternalPage.InternalEntry(
                    parentCtx.entries().get(sepIdx).separator(),
                    rightSnap.leftmostChild()
            );
            List<InternalPage.InternalEntry> merged = new ArrayList<>(nodeSnap.entries().size() + 1 + rightSnap.entries().size());
            merged.addAll(nodeSnap.entries());
            merged.add(pulled);
            merged.addAll(rightSnap.entries());
            if (InternalPage.totalBytesFor(merged) <= InternalPage.PAYLOAD_BUDGET) {
                mergeInternals(nodeSnap, rightSnap, merged, sepIdx);
                return;
            }
        }

        if (nodeSnap.entries().isEmpty()) {
            throw new IllegalStateException("Failed to rebalance empty non-root InternalPage " + nodeId);
        }
    }

    private boolean tryBorrowFromLeftInternal(
            InternalSnapshot target,
            ParentContext parentCtx,
            InternalSnapshot left
    ) throws IOException {
        boolean wasEmpty = target.entries().isEmpty();
        int sepIdx = parentCtx.childIdx() - 1;
        IndexEntry currentParentSep = parentCtx.entries().get(sepIdx).separator();

        int donorLeftmost = left.leftmostChild();
        List<InternalPage.InternalEntry> donorAfter = new ArrayList<>(left.entries());
        int targetLeftmost = target.leftmostChild();
        List<InternalPage.InternalEntry> targetAfter = new ArrayList<>(target.entries());

        List<Integer> movedChildren = new ArrayList<>();
        int donorBytes = InternalPage.totalBytesFor(donorAfter);
        int targetBytes = InternalPage.totalBytesFor(targetAfter);
        int moved = 0;

        while (donorAfter.size() > 1 && targetBytes < InternalPage.PREFERRED_MIN_BYTES) {
            InternalPage.InternalEntry donated = donorAfter.getLast();
            InternalPage.InternalEntry pulledDown = new InternalPage.InternalEntry(currentParentSep, targetLeftmost);

            int donatedCost = InternalPage.encodedByteSize(donated) + BPlusTreePage.SLOT_SIZE;
            int pulledCost = InternalPage.encodedByteSize(pulledDown) + BPlusTreePage.SLOT_SIZE;

            if (targetBytes + pulledCost > InternalPage.PAYLOAD_BUDGET) {
                break;
            }
            if (!wasEmpty && donorBytes - donatedCost < InternalPage.PREFERRED_MIN_BYTES) {
                break;
            }

            donorAfter.removeLast();
            targetAfter.addFirst(pulledDown);
            targetLeftmost = donated.rightChildPageId();
            movedChildren.add(targetLeftmost);
            currentParentSep = donated.separator();
            donorBytes -= donatedCost;
            targetBytes += pulledCost;
            moved++;
        }

        if (moved == 0) {
            return false;
        }
        int sepCost = InternalPage.encodedByteSize(new InternalPage.InternalEntry(currentParentSep, target.pageId()))
                + BPlusTreePage.SLOT_SIZE;
        if (!wasEmpty && targetBytes < InternalPage.PREFERRED_MIN_BYTES
                && donorBytes + targetBytes + sepCost <= InternalPage.PAYLOAD_BUDGET) {
            return false;
        }

        rewriteInternal(left.pageId(), donorLeftmost, donorAfter, left.parentId());
        rewriteInternal(target.pageId(), targetLeftmost, targetAfter, target.parentId());
        for (int childId : movedChildren) {
            setParentPageId(childId, target.pageId());
        }
        replaceSeparator(target.parentId(), sepIdx, currentParentSep);
        return true;
    }

    private boolean tryBorrowFromRightInternal(
            InternalSnapshot target,
            ParentContext parentCtx,
            InternalSnapshot right
    ) throws IOException {
        boolean wasEmpty = target.entries().isEmpty();
        int sepIdx = parentCtx.childIdx();
        IndexEntry currentParentSep = parentCtx.entries().get(sepIdx).separator();

        int targetLeftmost = target.leftmostChild();
        List<InternalPage.InternalEntry> targetAfter = new ArrayList<>(target.entries());
        int donorLeftmost = right.leftmostChild();
        List<InternalPage.InternalEntry> donorAfter = new ArrayList<>(right.entries());

        List<Integer> movedChildren = new ArrayList<>();
        int donorBytes = InternalPage.totalBytesFor(donorAfter);
        int targetBytes = InternalPage.totalBytesFor(targetAfter);
        int moved = 0;

        while (donorAfter.size() > 1 && targetBytes < InternalPage.PREFERRED_MIN_BYTES) {
            InternalPage.InternalEntry donated = donorAfter.getFirst();
            InternalPage.InternalEntry pulledDown = new InternalPage.InternalEntry(currentParentSep, donorLeftmost);

            int donatedCost = InternalPage.encodedByteSize(donated) + BPlusTreePage.SLOT_SIZE;
            int pulledCost = InternalPage.encodedByteSize(pulledDown) + BPlusTreePage.SLOT_SIZE;

            if (targetBytes + pulledCost > InternalPage.PAYLOAD_BUDGET) {
                break;
            }
            if (!wasEmpty && donorBytes - donatedCost < InternalPage.PREFERRED_MIN_BYTES) {
                break;
            }

            movedChildren.add(donorLeftmost);
            targetAfter.addLast(pulledDown);
            donorLeftmost = donated.rightChildPageId();
            currentParentSep = donated.separator();
            donorAfter.removeFirst();
            donorBytes -= donatedCost;
            targetBytes += pulledCost;
            moved++;
        }

        if (moved == 0) {
            return false;
        }
        int sepCost = InternalPage.encodedByteSize(new InternalPage.InternalEntry(currentParentSep, right.pageId()))
                + BPlusTreePage.SLOT_SIZE;
        if (!wasEmpty && targetBytes < InternalPage.PREFERRED_MIN_BYTES
                && targetBytes + donorBytes + sepCost <= InternalPage.PAYLOAD_BUDGET) {
            return false;
        }

        rewriteInternal(target.pageId(), targetLeftmost, targetAfter, target.parentId());
        rewriteInternal(right.pageId(), donorLeftmost, donorAfter, right.parentId());
        for (int childId : movedChildren) {
            setParentPageId(childId, target.pageId());
        }
        replaceSeparator(target.parentId(), sepIdx, currentParentSep);
        return true;
    }

    private void mergeInternals(
            InternalSnapshot left,
            InternalSnapshot right,
            List<InternalPage.InternalEntry> mergedEntries,
            int sepIdxToDelete
    ) throws IOException {
        rewriteInternal(left.pageId(), left.leftmostChild(), mergedEntries, left.parentId());
        setParentPageId(right.leftmostChild(), left.pageId());
        for (InternalPage.InternalEntry moved : right.entries()) {
            setParentPageId(moved.rightChildPageId(), left.pageId());
        }
        retirePage(right.pageId());
        removeInternalSeparatorAndRebalance(left.parentId(), sepIdxToDelete);
    }

    /**
     * Propagates a changed subtree minimum key upward through leftmost ancestors until an ancestor
     * separator routing to that subtree is updated.
     */
    private void propagateSubtreeMinimumChange(int nodePageId) throws IOException {
        IndexEntry newMin = findSubtreeMin(nodePageId);
        if (newMin == null) {
            return;
        }

        int currPageId = nodePageId;
        while (true) {
            int parentId = readParentPageId(currPageId);
            if (parentId == Constants.INVALID_PAGE_ID) {
                return;
            }
            int childIdx = findChildIndexInParent(parentId, currPageId);
            if (childIdx > 0) {
                replaceSeparator(parentId, childIdx - 1, newMin);
                return;
            }
            currPageId = parentId;
        }
    }

    private void replaceSeparator(int internalPageId, int sepIdx, IndexEntry newSeparator) throws IOException {
        ReplaceSepOutcome outcome = mutatePage(internalPageId, scratch -> {
            InternalPage internal = InternalPage.open(scratch, keyType);
            if (internal.replaceSeparator(sepIdx, newSeparator)) {
                return new ReplaceSepOutcome(true, -1, Constants.INVALID_PAGE_ID, null);
            }
            return new ReplaceSepOutcome(
                    false,
                    internal.getLeftmostChildPageId(),
                    internal.getParentPageId(),
                    internal.getAllEntries()
            );
        });

        if (!outcome.replaced()) {
            List<InternalPage.InternalEntry> entries = outcome.entries();
            int rightChild = entries.get(sepIdx).rightChildPageId();
            entries.set(sepIdx, new InternalPage.InternalEntry(newSeparator, rightChild));
            splitInternalEntries(internalPageId, outcome.grandParentId(), outcome.leftmost(), entries);
        }
    }

    private IndexEntry findSubtreeMin(int startPageId) throws IOException {
        int currId = startPageId;
        while (true) {
            int nextChild;
            Page page = bpm.fetchPage(currId);
            try {
                page.lockRead();
                try {
                    byte type = BPlusTreePage.readPageType(page, keyType);
                    if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                        LeafPage leaf = LeafPage.open(page, keyType);
                        return leaf.getEntryCount() == 0 ? null : leaf.getEntry(0);
                    }
                    nextChild = InternalPage.open(page, keyType).getLeftmostChildPageId();
                } finally {
                    page.unlockRead();
                }
            } finally {
                bpm.unpinPage(currId, false);
            }
            currId = nextChild;
        }
    }

    private int chooseLeafSplitIndex(List<IndexEntry> combined) {
        int totalBytes = LeafPage.totalBytesFor(combined);
        int leftBytes = 0;
        int bestSplit = -1;
        int bestDiff = Integer.MAX_VALUE;

        for (int i = 0; i < combined.size() - 1; i++) {
            leftBytes += LeafPage.encodedByteSize(combined.get(i)) + BPlusTreePage.SLOT_SIZE;
            int rightBytes = totalBytes - leftBytes;
            if (leftBytes <= LeafPage.PAYLOAD_BUDGET && rightBytes <= LeafPage.PAYLOAD_BUDGET) {
                int diff = Math.abs(leftBytes - rightBytes);
                if (diff < bestDiff) {
                    bestDiff = diff;
                    bestSplit = i + 1;
                }
            }
        }
        if (bestSplit < 0) {
            throw new IllegalStateException("Unable to find valid LeafPage split index");
        }
        return bestSplit;
    }

    private int chooseInternalSplitIndex(List<InternalPage.InternalEntry> combined) {
        int totalBytes = InternalPage.totalBytesFor(combined);
        int leftBytes = 0;
        int bestSplit = -1;
        int bestDiff = Integer.MAX_VALUE;

        for (int m = 1; m <= combined.size() - 2; m++) {
            leftBytes += InternalPage.encodedByteSize(combined.get(m - 1)) + BPlusTreePage.SLOT_SIZE;
            int middleBytes = InternalPage.encodedByteSize(combined.get(m)) + BPlusTreePage.SLOT_SIZE;
            int rightBytes = totalBytes - leftBytes - middleBytes;
            if (leftBytes <= InternalPage.PAYLOAD_BUDGET && rightBytes <= InternalPage.PAYLOAD_BUDGET) {
                int diff = Math.abs(leftBytes - rightBytes);
                if (diff < bestDiff) {
                    bestDiff = diff;
                    bestSplit = m;
                }
            }
        }
        if (bestSplit < 0) {
            throw new IllegalStateException("Unable to find valid InternalPage split index");
        }
        return bestSplit;
    }

    private int findFirstIndexInList(List<IndexEntry> entries, IndexKey key, boolean inclusive) {
        int low = 0;
        int high = entries.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            int cmp = entries.get(mid).key().compareTo(key);
            boolean satisfied = inclusive ? cmp >= 0 : cmp > 0;
            if (satisfied) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        return low;
    }

    private void rewriteLeaf(int pageId, List<IndexEntry> entries, int parentId, int prevId, int nextId) throws IOException {
        mutatePage(pageId, scratch -> {
            LeafPage.open(scratch, keyType).rewrite(entries, parentId, prevId, nextId);
            return null;
        });
    }

    private void rewriteInternal(
            int pageId,
            int leftmostChild,
            List<InternalPage.InternalEntry> entries,
            int parentId
    ) throws IOException {
        mutatePage(pageId, scratch -> {
            InternalPage.open(scratch, keyType).rewrite(leftmostChild, entries, parentId);
            return null;
        });
    }

    private void setParentPageId(int childPageId, int parentPageId) throws IOException {
        mutatePage(childPageId, scratch -> {
            byte type = BPlusTreePage.readPageType(scratch, keyType);
            if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                LeafPage.open(scratch, keyType).setParentPageId(parentPageId);
            } else {
                InternalPage.open(scratch, keyType).setParentPageId(parentPageId);
            }
            return null;
        });
    }

    private byte readPageType(int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                return BPlusTreePage.readPageType(page, keyType);
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private int readPageMagic(int pageId) throws IOException {
        return readPageMagic(bpm, pageId);
    }

    private static int readPageMagic(BufferPoolManager bpm, int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                return page.asByteBuffer().getInt(BPlusTreePage.MAGIC_OFFSET);
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private int readParentPageId(int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                byte type = BPlusTreePage.readPageType(page, keyType);
                if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                    return LeafPage.open(page, keyType).getParentPageId();
                }
                return InternalPage.open(page, keyType).getParentPageId();
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private int readInternalLeftmost(int pageId) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockRead();
            try {
                return InternalPage.open(page, keyType).getLeftmostChildPageId();
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private int findChildIndexInParent(int parentId, int childPageId) throws IOException {
        Page page = bpm.fetchPage(parentId);
        try {
            page.lockRead();
            try {
                return InternalPage.open(page, keyType).findChildIndex(childPageId);
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(parentId, false);
        }
    }

    private LeafSnapshot readLeafSnapshot(int leafId) throws IOException {
        Page page = bpm.fetchPage(leafId);
        try {
            page.lockRead();
            try {
                LeafPage leaf = LeafPage.open(page, keyType);
                return new LeafSnapshot(
                        leafId,
                        leaf.getParentPageId(),
                        leaf.getPrevPageId(),
                        leaf.getNextPageId(),
                        leaf.getAllEntries()
                );
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(leafId, false);
        }
    }

    private InternalSnapshot readInternalSnapshot(int internalId) throws IOException {
        Page page = bpm.fetchPage(internalId);
        try {
            page.lockRead();
            try {
                InternalPage internal = InternalPage.open(page, keyType);
                return new InternalSnapshot(
                        internalId,
                        internal.getParentPageId(),
                        internal.getLeftmostChildPageId(),
                        internal.getAllEntries()
                );
            } finally {
                page.unlockRead();
            }
        } finally {
            bpm.unpinPage(internalId, false);
        }
    }

    private ParentContext readParentContext(int parentId, int childPageId) throws IOException {
        InternalSnapshot snap = readInternalSnapshot(parentId);
        List<Integer> children = new ArrayList<>(snap.entries().size() + 1);
        children.add(snap.leftmostChild());
        for (InternalPage.InternalEntry e : snap.entries()) {
            children.add(e.rightChildPageId());
        }
        int childIdx = -1;
        for (int i = 0; i < children.size(); i++) {
            if (children.get(i) == childPageId) {
                childIdx = i;
                break;
            }
        }
        if (childIdx < 0) {
            throw new IllegalStateException("Child " + childPageId + " not found in parent " + parentId);
        }
        int leftSibId = childIdx > 0 ? children.get(childIdx - 1) : Constants.INVALID_PAGE_ID;
        int rightSibId = childIdx + 1 < children.size() ? children.get(childIdx + 1) : Constants.INVALID_PAGE_ID;
        return new ParentContext(childIdx, leftSibId, rightSibId, snap.entries());
    }

    private void retirePage(int pageId) {
        if (txRuntime == null) {
            if (!bpm.deletePage(pageId)) {
                throw new IllegalStateException("Cannot retire pinned B+Tree page " + pageId);
            }
            livePages.remove(pageId);
            pageOwnership.releasePage(pageId);
            return;
        }
        // Keep buffer frame & PageOwnership intact until durable commit so rollback/CLR undo stay safe.
        livePages.remove(pageId);
        long walLsn = txRuntime.manager().requireActiveTransaction().getLastLSN();
        ownershipJournal.add(new OwnershipEvent(EventKind.RETIRE, pageId, walLsn));
    }

    /**
     * Releases all page claims and (in legacy mode) deletes buffer pool frames for an aborted index creation.
     */
    void abortAndReleasePages() {
        treeLock.writeLock().lock();
        try {
            if (txRuntime == null) {
                for (int pageId : new ArrayList<>(livePages)) {
                    bpm.deletePage(pageId);
                    pageOwnership.releasePage(pageId);
                }
            } else {
                for (int pageId : new ArrayList<>(livePages)) {
                    pageOwnership.releasePage(pageId);
                }
                for (OwnershipEvent ev : ownershipJournal) {
                    pageOwnership.releasePage(ev.pageId());
                }
                ownershipJournal.clear();
                activeTxnId = -1L;
            }
            livePages.clear();
            this.unusable = true;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    void reconcileAfterCommit(Transaction tx) {
        Objects.requireNonNull(tx, "tx must not be null");
        treeLock.writeLock().lock();
        try {
            if (activeTxnId != tx.getId().value()) {
                return;
            }
            if (closed || unusable) {
                this.unusable = true;
                throw new IllegalStateException("Cannot commit-reconcile closed or unusable BPlusTree");
            }
            for (OwnershipEvent ev : ownershipJournal) {
                if (ev.kind() == EventKind.RETIRE && !livePages.contains(ev.pageId())) {
                    pageOwnership.releasePage(ev.pageId());
                }
            }
            ownershipJournal.clear();
            activeTxnId = -1L;
        } catch (RuntimeException | Error ex) {
            this.unusable = true;
            throw ex;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    void reconcileAfterRollback(Transaction tx, boolean fullRollback) throws IOException {
        reconcileAfterRollback(tx, fullRollback, tx.getBeginLSN());
    }

    void reconcileAfterRollback(Transaction tx, boolean fullRollback, long targetLSN) throws IOException {
        Objects.requireNonNull(tx, "tx must not be null");
        treeLock.writeLock().lock();
        try {
            if (activeTxnId != tx.getId().value()) {
                return;
            }
            if (closed || unusable) {
                this.unusable = true;
                throw new IllegalStateException("Cannot rollback-reconcile closed or unusable BPlusTree");
            }

            // 1. Distinguish rolled-back tree creation from rollback of an existing tree.
            boolean poppedRootCreate = !ownershipJournal.isEmpty()
                    && ownershipJournal.getFirst().kind() == EventKind.ALLOCATE
                    && ownershipJournal.getFirst().pageId() == rootPageId
                    && ownershipJournal.getFirst().walLSN() > targetLSN;
            if (poppedRootCreate) {
                if (readPageMagic(rootPageId) != 0) {
                    throw new IllegalStateException(
                            "Rolled-back B+Tree root page " + rootPageId + " is still initialized on disk"
                    );
                }
                for (OwnershipEvent ev : ownershipJournal) {
                    if (ev.kind() == EventKind.ALLOCATE) {
                        pageOwnership.releasePage(ev.pageId());
                    }
                }
                ownershipJournal.clear();
                livePages.clear();
                this.unusable = true;
                this.activeTxnId = -1L;
                return;
            }

            // 2. Validate & traverse restored tree BEFORE releasing any PageOwnership claims.
            Set<Integer> restoredReachable = new HashSet<>();
            List<Integer> leafOrder = new ArrayList<>();
            validateSubtree(rootPageId, Constants.INVALID_PAGE_ID, null, null, restoredReachable, leafOrder);
            for (int i = 0; i < leafOrder.size(); i++) {
                int leafId = leafOrder.get(i);
                int expectedPrev = i == 0 ? Constants.INVALID_PAGE_ID : leafOrder.get(i - 1);
                int expectedNext = i == leafOrder.size() - 1 ? Constants.INVALID_PAGE_ID : leafOrder.get(i + 1);
                Page page = bpm.fetchPage(leafId);
                try {
                    page.lockRead();
                    try {
                        LeafPage leaf = LeafPage.open(page, keyType);
                        if (leaf.getPrevPageId() != expectedPrev || leaf.getNextPageId() != expectedNext) {
                            throw new IllegalStateException(
                                    "Corrupted LeafPage sibling links during rollback on page " + leafId
                            );
                        }
                    } finally {
                        page.unlockRead();
                    }
                } finally {
                    bpm.unpinPage(leafId, false);
                }
            }
            for (int pageId : restoredReachable) {
                if (!pageOwnership.ownsPage(pageId)) {
                    throw new IllegalStateException(
                            "Restored reachable B+Tree page " + pageId + " is not claimed in PageOwnership"
                    );
                }
            }

            // 2. Verify no ALLOCATE event being popped remains reachable from restored root.
            int firstToPop = ownershipJournal.size();
            while (firstToPop > 0 && ownershipJournal.get(firstToPop - 1).walLSN() > targetLSN) {
                OwnershipEvent ev = ownershipJournal.get(firstToPop - 1);
                if (ev.kind() == EventKind.ALLOCATE && restoredReachable.contains(ev.pageId())) {
                    throw new IllegalStateException(
                            "Rolled-back allocated page " + ev.pageId()
                                    + " is still reachable from restored root " + rootPageId
                    );
                }
                firstToPop--;
            }

            // 3. Apply validated ownership releases for popped ALLOCATEs and truncate journal suffix.
            for (int i = ownershipJournal.size() - 1; i >= firstToPop; i--) {
                OwnershipEvent ev = ownershipJournal.remove(i);
                if (ev.kind() == EventKind.ALLOCATE) {
                    pageOwnership.releasePage(ev.pageId());
                }
            }

            // 4. Sync livePages and clear activeTxnId ONLY on fullRollback == true.
            livePages.clear();
            livePages.addAll(restoredReachable);
            if (fullRollback) {
                ownershipJournal.clear();
                activeTxnId = -1L;
            }
        } catch (IOException | RuntimeException | Error ex) {
            this.unusable = true;
            throw ex;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    int getOwnershipJournalSize() {
        treeLock.readLock().lock();
        try {
            return ownershipJournal.size();
        } finally {
            treeLock.readLock().unlock();
        }
    }

    long getActiveTxnId() {
        treeLock.readLock().lock();
        try {
            return activeTxnId;
        } finally {
            treeLock.readLock().unlock();
        }
    }

    private <R> R mutatePage(int pageId, PageEdit<R> edit) throws IOException {
        if (txRuntime == null) {
            Page page = bpm.fetchPage(pageId);
            try {
                page.lockWrite();
                try {
                    return edit.apply(page);
                } finally {
                    page.unlockWrite();
                }
            } finally {
                bpm.unpinPage(pageId, false);
            }
        }
        Transaction tx = txRuntime.manager().requireActiveTransaction();
        return txRuntime.mutator().mutate(tx, lockResource, pageId, edit).value();
    }

    private int allocNewPage(PageEdit<Void> initialEdit) throws IOException {
        if (txRuntime == null) {
            Page page = bpm.newPage();
            int newPageId = page.getPageId();
            boolean claimed = false;
            try {
                pageOwnership.claimPage(newPageId);
                claimed = true;
                livePages.add(newPageId);
                page.lockWrite();
                try {
                    initialEdit.apply(page);
                } finally {
                    page.unlockWrite();
                }
                return newPageId;
            } catch (RuntimeException | Error ex) {
                if (claimed) {
                    livePages.remove(newPageId);
                    pageOwnership.releasePage(newPageId);
                }
                throw ex;
            } finally {
                bpm.unpinPage(newPageId, false);
            }
        }

        Transaction tx = txRuntime.manager().requireActiveTransaction();
        AllocationResult<Void> alloc = txRuntime.mutator().allocate(tx, lockResource, initialEdit);
        int newPageId = alloc.pageId();
        pageOwnership.claimPage(newPageId);
        livePages.add(newPageId);
        ownershipJournal.add(new OwnershipEvent(EventKind.ALLOCATE, newPageId, alloc.allocLSN()));
        return newPageId;
    }

    @FunctionalInterface
    private interface TreeTxWork<R> {
        R run() throws IOException;
    }

    private <R> R runInExclusiveTx(TreeTxWork<R> work) throws IOException {
        return runInTx(LockMode.EXCLUSIVE, work);
    }

    private <R> R runInTx(LockMode mode, TreeTxWork<R> work) throws IOException {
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
            var latch = mode == LockMode.EXCLUSIVE ? treeLock.writeLock() : treeLock.readLock();
            latch.lock();
            try {
                ensureOperational();
                if (mode == LockMode.EXCLUSIVE) {
                    if (activeTxnId != -1L && activeTxnId != tx.getId().value()) {
                        throw new IllegalStateException(
                                "BPlusTree already has active transaction " + activeTxnId
                        );
                    }
                    this.activeTxnId = tx.getId().value();
                }
                result = work.run();
            } finally {
                latch.unlock();
            }
            if (ownedTx) {
                txManager.commit(tx);
            }
            return result;
        } catch (IOException | RuntimeException | Error ex) {
            handleTxFailure(txManager, tx, ownedTx, savepoint, ex);
            if (!ownedTx && txManager.isFailStop()) {
                markUnusable();
            }
            throw ex;
        }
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

    private void unregisterCallbacks() {
        if (txRuntime == null) {
            return;
        }
        TransactionManager mgr = txRuntime.manager();
        mgr.removeRollbackReconciler(registeredRollbackReconciler);
        mgr.removeCommitReconciler(registeredCommitReconciler);
    }

    private void closeSilentlyOnAbort(Throwable primary) {
        try {
            close();
        } catch (RuntimeException | Error cleanupEx) {
            primary.addSuppressed(cleanupEx);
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
            if (bpm.isWalEnforced()) {
                throw new IllegalStateException("WAL-enforced BPlusTree requires TxRuntime");
            }
            return;
        }
        if (txPolicy != DirectTxPolicy.AUTO_COMMIT) {
            throw new IllegalArgumentException("Transactional BPlusTree requires DirectTxPolicy.AUTO_COMMIT");
        }
        if (lockResource == null) {
            throw new IllegalArgumentException("Transactional BPlusTree requires a non-null LockResource");
        }
        if (!bpm.isWalEnforced() || bpm.getWalController() != txRuntime.manager().getLogManager()) {
            throw new IllegalStateException("BPlusTree TxRuntime and BufferPoolManager must share one WAL");
        }
    }

    private void validateKeyType(IndexKey key) {
        if (key.getType() != this.keyType) {
            throw new IllegalArgumentException("Expected IndexKey type " + this.keyType + ", got " + key.getType());
        }
    }

    private void ensureOperational() {
        if (closed) {
            throw new IllegalStateException("BPlusTree is closed");
        }
        if (unusable || (txRuntime != null && txRuntime.manager().isFailStop())) {
            throw new IllegalStateException("BPlusTree is in an unusable fail-stop state");
        }
    }

    private record LeafInsertAttempt(
            boolean inserted,
            List<IndexEntry> existingEntries,
            int parentId,
            int prevId,
            int nextId
    ) {
    }

    private record LeafDeleteAttempt(
            boolean deleted,
            boolean firstEntryChanged,
            int parentId,
            int entryCountAfter,
            int usedBytesAfter
    ) {
    }

    private record InternalInsertAttempt(
            boolean inserted,
            int leftmostChild,
            List<InternalPage.InternalEntry> existingEntries,
            int grandParentId
    ) {
    }

    private record InternalDeleteOutcome(int parentId, int entryCount, int usedBytes) {
    }

    private record ReplaceSepOutcome(
            boolean replaced,
            int leftmost,
            int grandParentId,
            List<InternalPage.InternalEntry> entries
    ) {
    }

    private record LeafSnapshot(
            int pageId,
            int parentId,
            int prevId,
            int nextId,
            List<IndexEntry> entries
    ) {
    }

    private record InternalSnapshot(
            int pageId,
            int parentId,
            int leftmostChild,
            List<InternalPage.InternalEntry> entries
    ) {
    }

    private record ParentContext(
            int childIdx,
            int leftSiblingId,
            int rightSiblingId,
            List<InternalPage.InternalEntry> entries
    ) {
    }
}
