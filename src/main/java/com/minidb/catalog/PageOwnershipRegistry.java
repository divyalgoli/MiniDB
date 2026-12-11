package com.minidb.catalog;

import com.minidb.common.PageOwnership;

import java.util.HashSet;
import java.util.Set;

/**
 * Shared physical page ownership registry ensuring Page 0, catalog heaps, user table heaps,
 * and B+Tree index pages claim disjoint physical page IDs.
 */
final class PageOwnershipRegistry implements PageOwnership {

    private final Set<Integer> claimedPages = new HashSet<>();

    @Override
    public synchronized void claimPage(int pageId) {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        if (!claimedPages.add(pageId)) {
            throw new IllegalStateException("Overlapping physical page ownership detected at page " + pageId);
        }
    }

    @Override
    public synchronized void releasePage(int pageId) {
        claimedPages.remove(pageId);
    }

    @Override
    public synchronized boolean ownsPage(int pageId) {
        return claimedPages.contains(pageId);
    }
}
