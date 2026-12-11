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
import java.util.Objects;

/**
 * 4096-byte B+Tree internal node storing {@code leftmostChildPageId} plus sorted
 * {@code (separatorEntry, rightChildPageId)} pairs.
 */
public final class InternalPage extends BPlusTreePage {

    public static final int HEADER_SIZE = 24;
    public static final int PAYLOAD_BUDGET = Constants.PAGE_SIZE - HEADER_SIZE;
    public static final int PREFERRED_MIN_BYTES = PAYLOAD_BUDGET / 2;

    private static final int LEFTMOST_CHILD_OFFSET = LINK_OR_LEFTMOST_OFFSET; // 16

    public record InternalEntry(IndexEntry separator, int rightChildPageId) {
        public InternalEntry {
            Objects.requireNonNull(separator, "separator must not be null");
            if (rightChildPageId < 0) {
                throw new IllegalArgumentException("rightChildPageId must be >= 0, got " + rightChildPageId);
            }
        }
    }

    private InternalPage(Page page, DataType keyType) {
        super(page, keyType, HEADER_SIZE);
    }

    public static InternalPage init(Page page, DataType keyType, int parentPageId, int leftmostChildPageId) {
        if (leftmostChildPageId < 0) {
            throw new IllegalArgumentException("leftmostChildPageId must be >= 0");
        }
        page.markDirty();
        InternalPage internal = new InternalPage(page, keyType);
        internal.initCommonHeader(PAGE_TYPE_INTERNAL, parentPageId);
        page.asByteBuffer().putInt(LEFTMOST_CHILD_OFFSET, leftmostChildPageId);
        return internal;
    }

    public static InternalPage open(Page page, DataType keyType) {
        InternalPage internal = new InternalPage(page, keyType);
        internal.validateIntegrity();
        return internal;
    }

    public int getLeftmostChildPageId() {
        return page.asByteBuffer().getInt(LEFTMOST_CHILD_OFFSET);
    }

    public void setLeftmostChildPageId(int childPageId) {
        if (childPageId < 0) {
            throw new IllegalArgumentException("leftmostChildPageId must be >= 0");
        }
        page.markDirty();
        page.asByteBuffer().putInt(LEFTMOST_CHILD_OFFSET, childPageId);
    }

    public InternalEntry getEntry(int index) {
        int count = getEntryCount();
        if (index < 0 || index >= count) {
            throw new IndexOutOfBoundsException("Internal slot " + index + " out of [0, " + count + ")");
        }
        return decodeEntry(getSlotOffset(index), getSlotLength(index));
    }

    public List<InternalEntry> getAllEntries() {
        int count = getEntryCount();
        List<InternalEntry> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(decodeEntry(getSlotOffset(i), getSlotLength(i)));
        }
        return list;
    }

    /**
     * Returns all child page IDs in left-to-right order ({@code entryCount + 1} IDs).
     */
    public List<Integer> getAllChildPageIds() {
        int count = getEntryCount();
        List<Integer> children = new ArrayList<>(count + 1);
        children.add(getLeftmostChildPageId());
        for (int i = 0; i < count; i++) {
            children.add(getEntry(i).rightChildPageId());
        }
        return children;
    }

    /**
     * Returns the 0-based child position ({@code 0} = leftmostChild, {@code i >= 1} = entry(i-1).rightChild).
     */
    public int findChildIndex(int childPageId) {
        if (getLeftmostChildPageId() == childPageId) {
            return 0;
        }
        int count = getEntryCount();
        for (int i = 0; i < count; i++) {
            if (getEntry(i).rightChildPageId() == childPageId) {
                return i + 1;
            }
        }
        throw new IllegalStateException("Child page " + childPageId + " not found in internal node " + getPageId());
    }

    /**
     * Routes a composite {@link IndexEntry} to the appropriate child page ID.
     */
    public int lookupChild(IndexEntry target) {
        int count = getEntryCount();
        int low = 0;
        int high = count - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            int cmp = getEntry(mid).separator().compareTo(target);
            if (cmp <= 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return low == 0 ? getLeftmostChildPageId() : getEntry(low - 1).rightChildPageId();
    }

    /**
     * Routes a key-only range lower bound without synthetic RIDs:
     * - If {@code inclusive}: descends to the leftmost child that may contain {@code key}
     *   (stops at first separator with {@code sep.key() >= key}).
     * - If {@code !inclusive}: skips all entries {@code <= key} (stops at first separator with {@code sep.key() > key}).
     */
    public int lookupChildForKeyLowerBound(IndexKey key, boolean inclusive) {
        int count = getEntryCount();
        int low = 0;
        int high = count;
        while (low < high) {
            int mid = (low + high) >>> 1;
            int cmp = getEntry(mid).separator().key().compareTo(key);
            boolean goLeft = inclusive ? cmp >= 0 : cmp > 0;
            if (goLeft) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        return low == 0 ? getLeftmostChildPageId() : getEntry(low - 1).rightChildPageId();
    }

    /**
     * Attempts to replace separator {@code index}'s key/RID (preserving its {@code rightChildPageId}).
     *
     * @return {@code true} if replaced, {@code false} if a longer key requires splitting this node
     */
    public boolean replaceSeparator(int index, IndexEntry newSeparator) {
        int rightChild = getEntry(index).rightChildPageId();
        InternalEntry replacement = new InternalEntry(newSeparator, rightChild);
        byte[] encoded = encodeEntry(replacement);
        int oldLen = getSlotLength(index);

        if (encoded.length <= oldLen) {
            page.markDirty();
            int offset = getSlotOffset(index);
            System.arraycopy(encoded, 0, page.getData(), offset, encoded.length);
            writeSlot(index, offset, encoded.length);
            return true;
        }

        if (getContiguousFreeSpace() < encoded.length) {
            compact();
            if (getContiguousFreeSpace() < encoded.length) {
                // Account for oldLen also becoming dead space once compacted without the old slot payload.
                int totalFreeIfReplaced = getContiguousFreeSpace() + oldLen;
                if (totalFreeIfReplaced < encoded.length) {
                    return false;
                }
                List<InternalEntry> entries = getAllEntries();
                entries.set(index, replacement);
                rewrite(getLeftmostChildPageId(), entries, getParentPageId());
                return true;
            }
        } else {
            page.markDirty();
        }

        int newOffset = getFreeSpacePointer() - encoded.length;
        System.arraycopy(encoded, 0, page.getData(), newOffset, encoded.length);
        writeSlot(index, newOffset, encoded.length);
        setFreeSpacePointer(newOffset);
        return true;
    }

    /**
     * Inserts {@code entry} in sorted separator order if space permits.
     *
     * @return {@code true} if inserted, {@code false} if this internal page must split
     */
    public boolean insertEntry(InternalEntry entry) {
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
        int insertPos = 0;
        while (insertPos < count && getEntry(insertPos).separator().compareTo(entry.separator()) < 0) {
            insertPos++;
        }

        int newOffset = getFreeSpacePointer() - encoded.length;
        System.arraycopy(encoded, 0, page.getData(), newOffset, encoded.length);
        shiftSlotsRight(insertPos, count);
        writeSlot(insertPos, newOffset, encoded.length);
        setEntryCount(count + 1);
        setFreeSpacePointer(newOffset);
        return true;
    }

    public void deleteEntryAt(int index) {
        int count = getEntryCount();
        if (index < 0 || index >= count) {
            throw new IndexOutOfBoundsException("Internal slot " + index + " out of [0, " + count + ")");
        }
        page.markDirty();
        shiftSlotsLeft(index, count);
        setEntryCount(count - 1);
    }

    public void rewrite(int leftmostChildPageId, List<InternalEntry> entries, int parentPageId) {
        if (leftmostChildPageId < 0) {
            throw new IllegalArgumentException("leftmostChildPageId must be >= 0");
        }
        int totalBytes = totalBytesFor(entries);
        if (totalBytes > PAYLOAD_BUDGET) {
            throw new IllegalStateException(
                    "Internal entries exceed budget: " + totalBytes + " > " + PAYLOAD_BUDGET
            );
        }
        page.markDirty();
        Arrays.fill(page.getData(), (byte) 0);
        initCommonHeader(PAGE_TYPE_INTERNAL, parentPageId);
        setLeftmostChildPageId(leftmostChildPageId);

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

    public static int encodedByteSize(InternalEntry entry) {
        return entry.separator().key().encodedLength() + 12; // 8B RID + 4B rightChildPageId
    }

    public static int totalBytesFor(List<InternalEntry> entries) {
        int total = entries.size() * SLOT_SIZE;
        for (InternalEntry e : entries) {
            total += encodedByteSize(e);
        }
        return total;
    }

    private byte[] encodeEntry(InternalEntry entry) {
        int size = encodedByteSize(entry);
        ByteBuffer buf = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        entry.separator().key().writeTo(buf);
        buf.putInt(entry.separator().rid().pageId());
        buf.putInt(entry.separator().rid().slotId());
        buf.putInt(entry.rightChildPageId());
        return buf.array();
    }

    private InternalEntry decodeEntry(int offset, int length) {
        ByteBuffer buf = ByteBuffer.wrap(page.getData(), offset, length).order(ByteOrder.LITTLE_ENDIAN);
        IndexKey key = IndexKey.decode(buf, keyType);
        if (buf.remaining() != 12) {
            throw new IllegalStateException(
                    "Corrupted InternalPage entry: expected 12 trailing bytes, got " + buf.remaining()
            );
        }
        int ridPage = buf.getInt();
        int ridSlot = buf.getInt();
        int rightChild = buf.getInt();
        try {
            return new InternalEntry(new IndexEntry(key, new RID(ridPage, ridSlot)), rightChild);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("Corrupted InternalPage entry", ex);
        }
    }

    private void validateIntegrity() {
        validateCommon(PAGE_TYPE_INTERNAL);
        if (getLeftmostChildPageId() < 0) {
            throw new IllegalStateException("Corrupted InternalPage leftmostChildPageId=" + getLeftmostChildPageId());
        }
        int count = getEntryCount();
        IndexEntry prev = null;
        for (int i = 0; i < count; i++) {
            InternalEntry curr = decodeEntry(getSlotOffset(i), getSlotLength(i));
            if (prev != null && prev.compareTo(curr.separator()) >= 0) {
                throw new IllegalStateException("Corrupted InternalPage: separators are not strictly sorted");
            }
            prev = curr.separator();
        }
    }
}
