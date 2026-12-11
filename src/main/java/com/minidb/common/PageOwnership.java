package com.minidb.common;

/**
 * Shared physical page ownership contract preventing page ID collisions across tables and indexes.
 */
public interface PageOwnership {

    /**
     * Claims exclusive ownership of {@code pageId}.
     *
     * @throws IllegalStateException if {@code pageId} is already claimed
     */
    void claimPage(int pageId);

    /**
     * Releases ownership of {@code pageId} (e.g., after retiring a page or aborting allocation).
     */
    void releasePage(int pageId);

    /**
     * Returns {@code true} if {@code pageId} is currently claimed.
     */
    boolean ownsPage(int pageId);
}
