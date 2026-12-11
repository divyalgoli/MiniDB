package com.minidb.common;

/**
 * Immutable physical record identifier pointing to a slot within a disk page.
 *
 * @param pageId zero-based page identifier (must be {@code >= 0})
 * @param slotId zero-based slot index within the page (must be {@code >= 0})
 */
public record RID(int pageId, int slotId) {

    public RID {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        if (slotId < 0) {
            throw new IllegalArgumentException("slotId must be >= 0, got " + slotId);
        }
    }
}
