package com.minidb.catalog;

import java.util.HashSet;
import java.util.Set;

/**
 * Shared physical page ownership registry ensuring Page 0, the catalog heap, and every
 * user table heap claim disjoint physical page IDs.
 */
final class PageOwnershipRegistry {

    private final Set<Integer> claimedPages = new HashSet<>();

    synchronized void claim(int pageId) {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        if (!claimedPages.add(pageId)) {
            throw new IllegalStateException("Overlapping physical page ownership detected at page " + pageId);
        }
    }

    synchronized void release(int pageId) {
        claimedPages.remove(pageId);
    }

    synchronized boolean isClaimed(int pageId) {
        return claimedPages.contains(pageId);
    }
}
