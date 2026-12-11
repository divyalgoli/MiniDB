package com.minidb.index;

import com.minidb.catalog.DataType;
import com.minidb.common.Constants;
import com.minidb.storage.Page;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;

/**
 * Shared binary helpers and header validation for 4096-byte B+Tree {@link InternalPage} and
 * {@link LeafPage} frames ({@code ByteOrder.LITTLE_ENDIAN}).
 */
public abstract class BPlusTreePage {

    public static final int MAGIC = 0x42545245; // "BTRE"
    public static final byte PAGE_TYPE_INTERNAL = 1;
    public static final byte PAGE_TYPE_LEAF = 2;

    protected static final int MAGIC_OFFSET = 0;
    protected static final int PAGE_TYPE_OFFSET = 4;
    protected static final int KEY_TYPE_OFFSET = 5;
    protected static final int ENTRY_COUNT_OFFSET = 8;
    protected static final int PARENT_PAGE_ID_OFFSET = 12;
    protected static final int LINK_OR_LEFTMOST_OFFSET = 16;
    protected static final int FREE_SPACE_POINTER_OFFSET = 20;

    public static final int SLOT_SIZE = 8;

    protected final Page page;
    protected final DataType keyType;
    private final int headerSize;

    protected BPlusTreePage(Page page, DataType keyType, int headerSize) {
        this.page = Objects.requireNonNull(page, "page must not be null");
        this.keyType = Objects.requireNonNull(keyType, "keyType must not be null");
        this.headerSize = headerSize;
    }

    /**
     * Reads and validates the page type tag from an existing B+Tree page.
     */
    public static byte readPageType(Page page, DataType expectedKeyType) {
        Objects.requireNonNull(page, "page must not be null");
        Objects.requireNonNull(expectedKeyType, "expectedKeyType must not be null");
        ByteBuffer buf = page.asByteBuffer();
        int magic = buf.getInt(MAGIC_OFFSET);
        if (magic != MAGIC) {
            throw new IllegalStateException("Corrupted B+Tree page: invalid magic 0x" + Integer.toHexString(magic));
        }
        byte pageType = buf.get(PAGE_TYPE_OFFSET);
        if (pageType != PAGE_TYPE_INTERNAL && pageType != PAGE_TYPE_LEAF) {
            throw new IllegalStateException("Corrupted B+Tree page: unknown pageType=" + pageType);
        }
        byte keyCode = buf.get(KEY_TYPE_OFFSET);
        DataType actualKeyType;
        try {
            actualKeyType = DataType.fromCode(keyCode);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException("Corrupted B+Tree page: invalid keyTypeCode=" + keyCode, ex);
        }
        if (actualKeyType != expectedKeyType) {
            throw new IllegalStateException(
                    "B+Tree page key type mismatch: expected " + expectedKeyType + ", got " + actualKeyType
            );
        }
        return pageType;
    }

    public int getPageId() {
        return page.getPageId();
    }

    public int getEntryCount() {
        return page.asByteBuffer().getInt(ENTRY_COUNT_OFFSET);
    }

    public int getParentPageId() {
        return page.asByteBuffer().getInt(PARENT_PAGE_ID_OFFSET);
    }

    public void setParentPageId(int parentPageId) {
        if (parentPageId < Constants.INVALID_PAGE_ID) {
            throw new IllegalArgumentException("Invalid parentPageId: " + parentPageId);
        }
        page.markDirty();
        page.asByteBuffer().putInt(PARENT_PAGE_ID_OFFSET, parentPageId);
    }

    public int getFreeSpacePointer() {
        return page.asByteBuffer().getInt(FREE_SPACE_POINTER_OFFSET);
    }

    public int getPayloadBudget() {
        return Constants.PAGE_SIZE - headerSize;
    }

    /**
     * Compacts active entries toward byte 4096 and returns total used bytes (slots + payloads).
     */
    public int compactAndGetUsedBytes() {
        compact();
        return getEntryCount() * SLOT_SIZE + (Constants.PAGE_SIZE - getFreeSpacePointer());
    }

    /**
     * Computes contiguous free space remaining between the slot directory and payload region.
     */
    public int getContiguousFreeSpace() {
        return getFreeSpacePointer() - (headerSize + getEntryCount() * SLOT_SIZE);
    }

    /**
     * Compacts active entry payloads tightly toward byte 4096 using a temporary buffer.
     */
    public void compact() {
        page.markDirty();
        compactInternal();
    }

    protected void compactInternal() {
        byte[] src = page.getData();
        byte[] temp = new byte[Constants.PAGE_SIZE];
        int count = getEntryCount();
        int headerAndDir = headerSize + count * SLOT_SIZE;
        System.arraycopy(src, 0, temp, 0, headerAndDir);

        ByteBuffer tempBuf = ByteBuffer.wrap(temp).order(ByteOrder.LITTLE_ENDIAN);
        int writePos = Constants.PAGE_SIZE;
        for (int i = 0; i < count; i++) {
            int offset = getSlotOffset(i);
            int length = getSlotLength(i);
            writePos -= length;
            System.arraycopy(src, offset, temp, writePos, length);
            tempBuf.putInt(slotOffsetField(i), writePos);
        }
        tempBuf.putInt(FREE_SPACE_POINTER_OFFSET, writePos);
        System.arraycopy(temp, 0, src, 0, Constants.PAGE_SIZE);
    }

    protected void initCommonHeader(byte pageType, int parentPageId) {
        ByteBuffer buf = page.asByteBuffer();
        buf.putInt(MAGIC_OFFSET, MAGIC);
        buf.put(PAGE_TYPE_OFFSET, pageType);
        buf.put(KEY_TYPE_OFFSET, keyType.getCode());
        buf.putShort(6, (short) 0);
        buf.putInt(ENTRY_COUNT_OFFSET, 0);
        buf.putInt(PARENT_PAGE_ID_OFFSET, parentPageId);
        buf.putInt(FREE_SPACE_POINTER_OFFSET, Constants.PAGE_SIZE);
    }

    protected void validateCommon(byte expectedPageType) {
        byte actualType = readPageType(page, keyType);
        if (actualType != expectedPageType) {
            throw new IllegalStateException(
                    "Expected B+Tree pageType=" + expectedPageType + ", got " + actualType
            );
        }
        int parent = getParentPageId();
        if (parent < Constants.INVALID_PAGE_ID) {
            throw new IllegalStateException("Corrupted B+Tree parentPageId=" + parent);
        }
        int count = getEntryCount();
        if (count < 0) {
            throw new IllegalStateException("Corrupted B+Tree entryCount=" + count);
        }
        long dirEnd = headerSize + (long) count * SLOT_SIZE;
        int freePtr = getFreeSpacePointer();
        if (freePtr < dirEnd || freePtr > Constants.PAGE_SIZE) {
            throw new IllegalStateException(
                    "Corrupted B+Tree freeSpacePointer=" + freePtr + ", dirEnd=" + dirEnd
            );
        }

        int[][] intervals = new int[count][];
        for (int i = 0; i < count; i++) {
            int offset = getSlotOffset(i);
            int length = getSlotLength(i);
            if (length <= 0 || offset < freePtr || (long) offset + length > Constants.PAGE_SIZE) {
                throw new IllegalStateException(
                        "Corrupted B+Tree slot " + i + ": offset=" + offset + ", length=" + length
                );
            }
            intervals[i] = new int[]{offset, length};
        }
        if (count > 1) {
            Arrays.sort(intervals, Comparator.comparingInt(a -> a[0]));
            for (int i = 0; i < count - 1; i++) {
                if (intervals[i][0] + intervals[i][1] > intervals[i + 1][0]) {
                    throw new IllegalStateException("Corrupted B+Tree page: overlapping entry payloads");
                }
            }
        }
    }

    protected int getSlotOffset(int index) {
        return page.asByteBuffer().getInt(slotOffsetField(index));
    }

    protected int getSlotLength(int index) {
        return page.asByteBuffer().getInt(slotLengthField(index));
    }

    protected void writeSlot(int index, int offset, int length) {
        ByteBuffer buf = page.asByteBuffer();
        buf.putInt(slotOffsetField(index), offset);
        buf.putInt(slotLengthField(index), length);
    }

    protected void setEntryCount(int count) {
        page.asByteBuffer().putInt(ENTRY_COUNT_OFFSET, count);
    }

    protected void setFreeSpacePointer(int freeSpacePointer) {
        page.asByteBuffer().putInt(FREE_SPACE_POINTER_OFFSET, freeSpacePointer);
    }

    protected int slotOffsetField(int index) {
        return headerSize + index * SLOT_SIZE;
    }

    protected int slotLengthField(int index) {
        return headerSize + index * SLOT_SIZE + 4;
    }

    protected void shiftSlotsRight(int fromIndex, int currentCount) {
        byte[] data = page.getData();
        int srcPos = slotOffsetField(fromIndex);
        int byteLen = (currentCount - fromIndex) * SLOT_SIZE;
        if (byteLen > 0) {
            System.arraycopy(data, srcPos, data, srcPos + SLOT_SIZE, byteLen);
        }
    }

    protected void shiftSlotsLeft(int removeIndex, int currentCount) {
        byte[] data = page.getData();
        int dstPos = slotOffsetField(removeIndex);
        int byteLen = (currentCount - removeIndex - 1) * SLOT_SIZE;
        if (byteLen > 0) {
            System.arraycopy(data, dstPos + SLOT_SIZE, data, dstPos, byteLen);
        }
    }
}
