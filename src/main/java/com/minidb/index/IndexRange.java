package com.minidb.index;

/**
 * Key-only range bounds for B+Tree lookups and scans without synthetic sentinel {@code RID}s.
 *
 * @param lowKey        inclusive/exclusive lower bound, or {@code null} if unbounded below
 * @param lowInclusive  whether {@code lowKey} itself matches
 * @param highKey       inclusive/exclusive upper bound, or {@code null} if unbounded above
 * @param highInclusive whether {@code highKey} itself matches
 */
public record IndexRange(
        IndexKey lowKey,
        boolean lowInclusive,
        IndexKey highKey,
        boolean highInclusive
) {

    public IndexRange {
        if (lowKey != null && highKey != null && lowKey.getType() != highKey.getType()) {
            throw new IllegalArgumentException(
                    "Range bounds must share the same DataType: " + lowKey.getType() + " vs " + highKey.getType()
            );
        }
    }

    public static IndexRange equalTo(IndexKey key) {
        return new IndexRange(key, true, key, true);
    }

    public boolean isStaticallyEmpty() {
        if (lowKey == null || highKey == null) {
            return false;
        }
        int cmp = lowKey.compareTo(highKey);
        return cmp > 0 || (cmp == 0 && !(lowInclusive && highInclusive));
    }
}
