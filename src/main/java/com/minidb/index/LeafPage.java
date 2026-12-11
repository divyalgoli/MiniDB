package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.common.Constants;
import com.minidb.common.RID;
import com.minidb.storage.Page;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * 4096-byte B+Tree leaf page storing sorted {@link IndexEntry} records and doubly-linked
 * sibling pointers ({@code nextPageId}, {@code prevPageId}).
 */
public final class LeafPage extends BPlusTreePage {

    public static final int HEADER_SIZE = 28;
    public static final int PAYLOAD_BUDGET = Constants.PAGE_SIZE - HEADER_SIZE;
    public static final int PREFERRED_MIN_BYTES = PAYLOAD_BUDGET / 2;

    private static final int NEXT_PAGE_ID_OFFSET = LINK_OR_LEFTMOST_OFFSET; // 16
    private static final int PREV_PAGE_ID_OFFSET = 24;

    private LeafPage(Page page, DataType keyType) {
        super(page, keyType, HEADER_SIZE);
    }

    public static LeafPage init(Page page, DataType keyType, int parentPageId) {
        page.markDirty();
        LeafPage leaf = new LeafPage(page, keyType);
        leaf.initCommonHeader(PAGE_TYPE_LEAF, parentPageId);
        ByteBuffer buf = page.asByteBuffer();
        buf.putInt(NEXT_PAGE_ID_OFFSET, Constants.INVALID_PAGE_ID);
        buf.putInt(PREV_PAGE_ID_OFFSET, Constants.INVALID_PAGE_ID);
        return leaf;
    }

    public static LeafPage open(Page page, DataType keyType) {
        LeafPage leaf = new LeafPage(page, keyType);
        leaf.validateIntegrity();
        return leaf;
    }

    public int getNextPageId() {
        return page.asByteBuffer().getInt(NEXT_PAGE_ID_OFFSET);
    }

    public void setNextPageId(int nextPageId) {
        if (nextPageId < Constants.INVALID_PAGE_ID) {
            throw new IllegalArgumentException("Invalid nextPageId: " + nextPageId);
        }
        page.markDirty();
        page.asByteBuffer().putInt(NEXT_PAGE_ID_OFFSET, nextPageId);
    }

    public int getPrevPageId() {
        return page.asByteBuffer().getInt(PREV_PAGE_ID_OFFSET);
    }

    public void setPrevPageId(int prevPageId) {
        if (prevPageId < Constants.INVALID_PAGE_ID) {
            throw new IllegalArgumentException("Invalid prevPageId: " + prevPageId);
        }
        page.markDirty();
        page.asByteBuffer().putInt(PREV_PAGE_ID_OFFSET, prevPageId);
    }

    public IndexEntry getEntry(int index) {
        int count = getEntryCount();
        if (index < 0 || index >= count) {
            throw new IndexOutOfBoundsException("Leaf slot " + index + " out of [0, " + count + ")");
        }
        return decodeEntry(getSlotOffset(index), getSlotLength(index));
    }

    public List<IndexEntry> getAllEntries() {
        int count = getEntryCount();
        List<IndexEntry> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(decodeEntry(getSlotOffset(i), getSlotLength(i)));
        }
        return list;
    }

    /**
     * Binary search for exact {@link IndexEntry}; returns non-negative index if found,
     * else {@code -(insertionPoint + 1)}.
     */
    public int findEntryIndex(IndexEntry target) {
        int low = 0;
        int high = getEntryCount() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            int cmp = getEntry(mid).compareTo(target);
            if (cmp < 0) {
                low = mid + 1;
            } else if (cmp > 0) {
                high = mid - 1;
            } else {
                return mid;
            }
        }
        return -(low + 1);
    }

    /**
     * Key-only binary search for the first slot satisfying {@code entry.key() >= key} (when
     * {@code inclusive}) or {@code entry.key() > key} (when {@code !inclusive}).
     */
    public int findFirstSlotForKey(IndexKey key, boolean inclusive) {
        int low = 0;
        int high = getEntryCount();
        while (low < high) {
            int mid = (low + high) >>> 1;
            int cmp = getEntry(mid).key().compareTo(key);
            boolean satisfied = inclusive ? cmp >= 0 : cmp > 0;
            if (satisfied) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        return low;
    }

    /**
     * Inserts {@code entry} in sorted order if it fits (compacting fragmented space if needed).
     *
     * @return {@code true} if inserted, {@code false} if the leaf lacks space (must split)
     * @throws IllegalArgumentException if an identical {@code (key, rid)} already exists
     */
    public boolean insertEntry(IndexEntry entry) {
        int idx = findEntryIndex(entry);
        if (idx >= 0) {
            throw new IllegalArgumentException("Duplicate IndexEntry in leaf: " + entry);
        }
        int insertPos = -(idx + 1);
        byte[] encoded = encodeEntry(entry);
        int needed = encoded.length + SLOT_SIZE;

        if (getContiguousFreeSpace() < needed) {
            compact();
            if (getContiguousFreeSpace() < needed) {
                return false;
            }
        } else {
            page.markDirty();
        }

        int count = getEntryCount();
        int newOffset = getFreeSpacePointer() - encoded.length;
        System.arraycopy(encoded, 0, page.getData(), newOffset, encoded.length);
        shiftSlotsRight(insertPos, count);
        writeSlot(insertPos, newOffset, encoded.length);
        setEntryCount(count + 1);
        setFreeSpacePointer(newOffset);
        return true;
    }

    /**
     * Removes {@code entry} if present. Returns {@code true} if deleted, {@code false} if not found.
     */
    public boolean deleteEntry(IndexEntry entry) {
        int idx = findEntryIndex(entry);
        if (idx < 0) {
            return false;
        }
        page.markDirty();
        int count = getEntryCount();
        shiftSlotsLeft(idx, count);
        setEntryCount(count - 1);
        return true;
    }

    /**
     * Rewrites all leaf contents cleanly from {@code entries} (which must already be sorted
     * and fit within {@link #PAYLOAD_BUDGET}).
     */
    public void rewrite(List<IndexEntry> entries, int parentPageId, int prevPageId, int nextPageId) {
        int totalBytes = totalBytesFor(entries);
        if (totalBytes > PAYLOAD_BUDGET) {
            throw new IllegalStateException(
                    "Entries exceed LeafPage budget: " + totalBytes + " > " + PAYLOAD_BUDGET
            );
        }
        page.markDirty();
        Arrays.fill(page.getData(), (byte) 0);
        initCommonHeader(PAGE_TYPE_LEAF, parentPageId);
        setPrevPageId(prevPageId);
        setNextPageId(nextPageId);

        byte[] data = page.getData();
        int writePos = Constants.PAGE_SIZE;
        for (int i = 0; i < entries.size(); i++) {
            byte[] encoded = encodeEntry(entries.get(i));
            writePos -= encoded.length;
            System.arraycopy(encoded, 0, data, writePos, encoded.length);
            writeSlot(i, writePos, encoded.length);
        }
        setEntryCount(entries.size());
        setFreeSpacePointer(writePos);
    }

    public static int encodedByteSize(IndexEntry entry) {
        return entry.key().encodedLength() + 8;
    }

    public static int totalBytesFor(List<IndexEntry> entries) {
        int total = entries.size() * SLOT_SIZE;
        for (IndexEntry e : entries) {
            total += encodedByteSize(e);
        }
        return total;
    }

    private byte[] encodeEntry(IndexEntry entry) {
        int size = encodedByteSize(entry);
        ByteBuffer buf = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        entry.key().writeTo(buf);
        buf.putInt(entry.rid().pageId());
        buf.putInt(entry.rid().slotId());
        return buf.array();
    }

    private IndexEntry decodeEntry(int offset, int length) {
        ByteBuffer buf = ByteBuffer.wrap(page.getData(), offset, length).order(ByteOrder.LITTLE_ENDIAN);
        IndexKey key = IndexKey.decode(buf, keyType);
        if (buf.remaining() != 8) {
            throw new IllegalStateException("Corrupted LeafPage entry: expected 8 RID bytes, got " + buf.remaining());
        }
        int ridPage = buf.getInt();
        int ridSlot = buf.getInt();
        try {
            return new IndexEntry(key, new RID(ridPage, ridSlot));
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("Corrupted LeafPage RID", ex);
        }
    }

    private void validateIntegrity() {
        validateCommon(PAGE_TYPE_LEAF);
        if (getNextPageId() < Constants.INVALID_PAGE_ID || getPrevPageId() < Constants.INVALID_PAGE_ID) {
            throw new IllegalStateException("Corrupted LeafPage sibling link");
        }
        int count = getEntryCount();
        IndexEntry prev = null;
        for (int i = 0; i < count; i++) {
            IndexEntry curr = decodeEntry(getSlotOffset(i), getSlotLength(i));
            if (prev != null && prev.compareTo(curr) >= 0) {
                throw new IllegalStateException("Corrupted LeafPage: entries are not strictly sorted");
            }
            prev = curr;
        }
    }
}
