package com.minidb.index;

import com.minidb.common.RID;

import java.util.Objects;

/**
 * Composite B+Tree entry pairing an {@link IndexKey} with its target {@link RID} for unique
 * physical ordering of duplicate keys.
 */
public record IndexEntry(IndexKey key, RID rid) implements Comparable<IndexEntry> {

    public IndexEntry {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rid, "rid must not be null");
    }

    @Override
    public int compareTo(IndexEntry other) {
        Objects.requireNonNull(other, "other must not be null");
        int keyCmp = this.key.compareTo(other.key);
        if (keyCmp != 0) {
            return keyCmp;
        }
        int pageCmp = Integer.compare(this.rid.pageId(), other.rid.pageId());
        return pageCmp != 0 ? pageCmp : Integer.compare(this.rid.slotId(), other.rid.slotId());
    }
}
