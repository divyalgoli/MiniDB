package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;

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
public final class BPlusTree {

    @FunctionalInterface
    public interface RootChangeListener {
        void onRootChanged(int newRootPageId) throws IOException;
    }

    private final BufferPoolManager bpm;
    private final DataType keyType;
    private final PageOwnership pageOwnership;
    private final ReentrantReadWriteLock treeLock = new ReentrantReadWriteLock();
    private final RootChangeListener rootChangeListener;
    private final Set<Integer> livePages = new HashSet<>();

    private int rootPageId;
    private boolean unusable;

    private BPlusTree(
            BufferPoolManager bpm,
            DataType keyType,
            int rootPageId,
            PageOwnership pageOwnership,
            RootChangeListener rootChangeListener
    ) {
        this.bpm = bpm;
        this.keyType = keyType;
        this.rootPageId = rootPageId;
        this.pageOwnership = pageOwnership;
        this.rootChangeListener = rootChangeListener;
        this.unusable = false;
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
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(keyType, "keyType must not be null");
        Objects.requireNonNull(pageOwnership, "pageOwnership must not be null");
        Objects.requireNonNull(rootChangeListener, "rootChangeListener must not be null");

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
            BPlusTree tree = new BPlusTree(bpm, keyType, rootId, pageOwnership, rootChangeListener);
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
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(keyType, "keyType must not be null");
        Objects.requireNonNull(pageOwnership, "pageOwnership must not be null");
        Objects.requireNonNull(rootChangeListener, "rootChangeListener must not be null");
        if (rootPageId < 0) {
            throw new IllegalArgumentException("rootPageId must be >= 0, got " + rootPageId);
        }

        BPlusTree tree = new BPlusTree(bpm, keyType, rootPageId, pageOwnership, rootChangeListener);
        tree.validateAndClaimTree();
        return tree;
    }

    public DataType getKeyType() {
        return keyType;
    }

    public int getRootPageId() {
        treeLock.readLock().lock();
        try {
            return rootPageId;
        } finally {
            treeLock.readLock().unlock();
        }
    }

    public boolean isUnusable() {
        treeLock.readLock().lock();
        try {
            return unusable;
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

        treeLock.readLock().lock();
        try {
            ensureUsable();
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
        } finally {
            treeLock.readLock().unlock();
        }
    }

    /**
     * Scans all {@link IndexEntry} records in sorted order across all leaves (used for verification).
     */
    public List<IndexEntry> scanAllEntries() throws IOException {
        treeLock.readLock().lock();
        try {
            ensureUsable();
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
        treeLock.writeLock().lock();
        try {
            ensureUsable();
            int leafPageId = findLeafForEntry(entry);

            boolean inserted;
            List<IndexEntry> existingEntries = null;
            int parentId = Constants.INVALID_PAGE_ID;
            int prevId = Constants.INVALID_PAGE_ID;
            int nextId = Constants.INVALID_PAGE_ID;

            Page leafPage = bpm.fetchPage(leafPageId);
            try {
                leafPage.lockWrite();
                try {
                    LeafPage leaf = LeafPage.open(leafPage, keyType);
                    inserted = leaf.insertEntry(entry);
                    if (!inserted) {
                        existingEntries = leaf.getAllEntries();
                        parentId = leaf.getParentPageId();
                        prevId = leaf.getPrevPageId();
                        nextId = leaf.getNextPageId();
                    }
                } finally {
                    leafPage.unlockWrite();
                }
            } finally {
                bpm.unpinPage(leafPageId, false);
            }

            if (inserted) {
                return;
            }

            splitLeafAndInsert(leafPageId, existingEntries, parentId, prevId, nextId, entry);
        } finally {
            treeLock.writeLock().unlock();
        }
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
        treeLock.writeLock().lock();
        try {
            ensureUsable();
            int leafPageId = findLeafForEntry(target);

            boolean deleted;
            boolean firstEntryChanged = false;
            int parentId;
            int entryCountAfter;
            int usedBytesAfter;

            Page leafPage = bpm.fetchPage(leafPageId);
            try {
                leafPage.lockWrite();
                try {
                    LeafPage leaf = LeafPage.open(leafPage, keyType);
                    int idx = leaf.findEntryIndex(target);
                    if (idx < 0) {
                        return false;
                    }
                    firstEntryChanged = (idx == 0);
                    deleted = leaf.deleteEntry(target);
                    parentId = leaf.getParentPageId();
                    entryCountAfter = leaf.getEntryCount();
                    usedBytesAfter = leaf.compactAndGetUsedBytes();
                } finally {
                    leafPage.unlockWrite();
                }
            } finally {
                bpm.unpinPage(leafPageId, false);
            }

            if (!deleted) {
                return false;
            }
            if (parentId == Constants.INVALID_PAGE_ID) {
                return true;
            }

            if (entryCountAfter == 0 || usedBytesAfter < LeafPage.PREFERRED_MIN_BYTES) {
                rebalanceLeaf(leafPageId, firstEntryChanged);
            } else if (firstEntryChanged) {
                propagateSubtreeMinimumChange(leafPageId);
            }
            return true;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    /**
     * Validates structural, parent-pointer, sibling-link, and routing invariants across the entire tree.
     */
    public void validateStructure() throws IOException {
        treeLock.readLock().lock();
        try {
            ensureUsable();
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

        Page rightPage = bpm.newPage();
        int rightLeafId = rightPage.getPageId();
        boolean claimed = false;
        try {
            pageOwnership.claimPage(rightLeafId);
            claimed = true;
            livePages.add(rightLeafId);
            rightPage.lockWrite();
            try {
                LeafPage rightLeaf = LeafPage.init(rightPage, keyType, parentId);
                rightLeaf.rewrite(rightEntries, parentId, leftLeafId, oldNextId);
            } finally {
                rightPage.unlockWrite();
            }
        } catch (RuntimeException | Error ex) {
            if (claimed) {
                livePages.remove(rightLeafId);
                pageOwnership.releasePage(rightLeafId);
            }
            throw ex;
        } finally {
            bpm.unpinPage(rightLeafId, false);
        }

        Page leftPage = bpm.fetchPage(leftLeafId);
        try {
            leftPage.lockWrite();
            try {
                LeafPage leftLeaf = LeafPage.open(leftPage, keyType);
                leftLeaf.rewrite(leftEntries, parentId, leftPrevId, rightLeafId);
            } finally {
                leftPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(leftLeafId, false);
        }

        if (oldNextId != Constants.INVALID_PAGE_ID) {
            Page oldNextPage = bpm.fetchPage(oldNextId);
            try {
                oldNextPage.lockWrite();
                try {
                    LeafPage.open(oldNextPage, keyType).setPrevPageId(rightLeafId);
                } finally {
                    oldNextPage.unlockWrite();
                }
            } finally {
                bpm.unpinPage(oldNextId, false);
            }
        }

        insertIntoParent(parentId, leftLeafId, rightEntries.getFirst(), rightLeafId);
    }

    private void insertIntoParent(
            int parentId,
            int leftChildId,
            IndexEntry separator,
            int rightChildId
    ) throws IOException {
        if (parentId == Constants.INVALID_PAGE_ID) {
            Page rootPage = bpm.newPage();
            int newRootId = rootPage.getPageId();
            boolean claimed = false;
            try {
                pageOwnership.claimPage(newRootId);
                claimed = true;
                livePages.add(newRootId);
                rootPage.lockWrite();
                try {
                    InternalPage newRoot = InternalPage.init(rootPage, keyType, Constants.INVALID_PAGE_ID, leftChildId);
                    if (!newRoot.insertEntry(new InternalPage.InternalEntry(separator, rightChildId))) {
                        throw new IllegalStateException("Fresh internal root rejected single separator");
                    }
                } finally {
                    rootPage.unlockWrite();
                }
            } catch (RuntimeException | Error ex) {
                if (claimed) {
                    livePages.remove(newRootId);
                    pageOwnership.releasePage(newRootId);
                }
                throw ex;
            } finally {
                bpm.unpinPage(newRootId, false);
            }

            setParentPageId(leftChildId, newRootId);
            setParentPageId(rightChildId, newRootId);
            this.rootPageId = newRootId;
            rootChangeListener.onRootChanged(newRootId);
            return;
        }

        InternalPage.InternalEntry newInternalEntry = new InternalPage.InternalEntry(separator, rightChildId);
        boolean inserted;
        int leftmost = -1;
        List<InternalPage.InternalEntry> existing = null;
        int grandParentId = Constants.INVALID_PAGE_ID;

        Page parentPage = bpm.fetchPage(parentId);
        try {
            parentPage.lockWrite();
            try {
                InternalPage parent = InternalPage.open(parentPage, keyType);
                inserted = parent.insertEntry(newInternalEntry);
                if (!inserted) {
                    leftmost = parent.getLeftmostChildPageId();
                    existing = parent.getAllEntries();
                    grandParentId = parent.getParentPageId();
                }
            } finally {
                parentPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(parentId, false);
        }

        if (inserted) {
            return;
        }

        List<InternalPage.InternalEntry> combined = new ArrayList<>(existing.size() + 1);
        int insertPos = 0;
        while (insertPos < existing.size() && existing.get(insertPos).separator().compareTo(separator) < 0) {
            insertPos++;
        }
        combined.addAll(existing.subList(0, insertPos));
        combined.add(newInternalEntry);
        combined.addAll(existing.subList(insertPos, existing.size()));

        splitInternalEntries(parentId, grandParentId, leftmost, combined);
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

        Page rightPage = bpm.newPage();
        int rightInternalId = rightPage.getPageId();
        boolean claimed = false;
        try {
            pageOwnership.claimPage(rightInternalId);
            claimed = true;
            livePages.add(rightInternalId);
            rightPage.lockWrite();
            try {
                InternalPage rightNode = InternalPage.init(rightPage, keyType, grandParentId, rightLeftmostChild);
                rightNode.rewrite(rightLeftmostChild, rightEntries, grandParentId);
            } finally {
                rightPage.unlockWrite();
            }
        } catch (RuntimeException | Error ex) {
            if (claimed) {
                livePages.remove(rightInternalId);
                pageOwnership.releasePage(rightInternalId);
            }
            throw ex;
        } finally {
            bpm.unpinPage(rightInternalId, false);
        }

        Page leftPage = bpm.fetchPage(leftInternalId);
        try {
            leftPage.lockWrite();
            try {
                InternalPage leftNode = InternalPage.open(leftPage, keyType);
                leftNode.rewrite(leftmostChild, leftEntries, grandParentId);
            } finally {
                leftPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(leftInternalId, false);
        }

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
            Page nextPage = bpm.fetchPage(dropNextId);
            try {
                nextPage.lockWrite();
                try {
                    LeafPage.open(nextPage, keyType).setPrevPageId(keepId);
                } finally {
                    nextPage.unlockWrite();
                }
            } finally {
                bpm.unpinPage(dropNextId, false);
            }
        }
        retirePage(dropId);
        removeInternalSeparatorAndRebalance(parentId, sepIdxToDelete);
        if (propagateMinChange && !mergedEntries.isEmpty()) {
            propagateSubtreeMinimumChange(keepId);
        }
    }

    private void removeInternalSeparatorAndRebalance(int nodeId, int sepIdx) throws IOException {
        int parentId;
        int entryCount;
        int usedBytes;

        Page page = bpm.fetchPage(nodeId);
        try {
            page.lockWrite();
            try {
                InternalPage internal = InternalPage.open(page, keyType);
                internal.deleteEntryAt(sepIdx);
                parentId = internal.getParentPageId();
                entryCount = internal.getEntryCount();
                usedBytes = internal.compactAndGetUsedBytes();
            } finally {
                page.unlockWrite();
            }
        } finally {
            bpm.unpinPage(nodeId, false);
        }

        if (parentId == Constants.INVALID_PAGE_ID) {
            if (entryCount == 0) {
                int newRootId = readInternalLeftmost(nodeId);
                setParentPageId(newRootId, Constants.INVALID_PAGE_ID);
                retirePage(nodeId);
                this.rootPageId = newRootId;
                rootChangeListener.onRootChanged(newRootId);
            }
            return;
        }

        if (entryCount == 0 || usedBytes < InternalPage.PREFERRED_MIN_BYTES) {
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
        boolean replaced;
        int leftmost = -1;
        int grandParentId = Constants.INVALID_PAGE_ID;
        List<InternalPage.InternalEntry> entries = null;

        Page page = bpm.fetchPage(internalPageId);
        try {
            page.lockWrite();
            try {
                InternalPage internal = InternalPage.open(page, keyType);
                replaced = internal.replaceSeparator(sepIdx, newSeparator);
                if (!replaced) {
                    leftmost = internal.getLeftmostChildPageId();
                    grandParentId = internal.getParentPageId();
                    entries = internal.getAllEntries();
                }
            } finally {
                page.unlockWrite();
            }
        } finally {
            bpm.unpinPage(internalPageId, false);
        }

        if (!replaced) {
            int rightChild = entries.get(sepIdx).rightChildPageId();
            entries.set(sepIdx, new InternalPage.InternalEntry(newSeparator, rightChild));
            splitInternalEntries(internalPageId, grandParentId, leftmost, entries);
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
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockWrite();
            try {
                LeafPage.open(page, keyType).rewrite(entries, parentId, prevId, nextId);
            } finally {
                page.unlockWrite();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private void rewriteInternal(
            int pageId,
            int leftmostChild,
            List<InternalPage.InternalEntry> entries,
            int parentId
    ) throws IOException {
        Page page = bpm.fetchPage(pageId);
        try {
            page.lockWrite();
            try {
                InternalPage.open(page, keyType).rewrite(leftmostChild, entries, parentId);
            } finally {
                page.unlockWrite();
            }
        } finally {
            bpm.unpinPage(pageId, false);
        }
    }

    private void setParentPageId(int childPageId, int parentPageId) throws IOException {
        Page child = bpm.fetchPage(childPageId);
        try {
            child.lockWrite();
            try {
                byte type = BPlusTreePage.readPageType(child, keyType);
                if (type == BPlusTreePage.PAGE_TYPE_LEAF) {
                    LeafPage.open(child, keyType).setParentPageId(parentPageId);
                } else {
                    InternalPage.open(child, keyType).setParentPageId(parentPageId);
                }
            } finally {
                child.unlockWrite();
            }
        } finally {
            bpm.unpinPage(childPageId, false);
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
        if (!bpm.deletePage(pageId)) {
            throw new IllegalStateException("Cannot retire pinned B+Tree page " + pageId);
        }
        livePages.remove(pageId);
        pageOwnership.releasePage(pageId);
    }

    /**
     * Releases all page claims and deletes buffer pool frames for an aborted index creation.
     */
    void abortAndReleasePages() {
        treeLock.writeLock().lock();
        try {
            for (int pageId : new ArrayList<>(livePages)) {
                bpm.deletePage(pageId);
                pageOwnership.releasePage(pageId);
            }
            livePages.clear();
            this.unusable = true;
        } finally {
            treeLock.writeLock().unlock();
        }
    }

    private void validateKeyType(IndexKey key) {
        if (key.getType() != this.keyType) {
            throw new IllegalArgumentException("Expected IndexKey type " + this.keyType + ", got " + key.getType());
        }
    }

    private void ensureUsable() {
        if (unusable) {
            throw new IllegalStateException("BPlusTree is in an unusable fail-stop state");
        }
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
