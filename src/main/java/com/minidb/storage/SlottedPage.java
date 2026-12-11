package com.minidb.storage;

import com.minidb.common.Constants;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;
import java.util.Optional;

/**
 * Binary 4096-byte slotted page layout stored inside a {@link Page} using little-endian encoding.
 *
 * <p><strong>Binary layout:</strong>
 * <ul>
 *   <li>Bytes {@code 0..15}: 16-byte header ({@code nextPageId}, {@code prevPageId},
 *       {@code slotCount}, {@code freeSpacePointer})</li>
 *   <li>Bytes {@code 16 .. 16 + slotCount * 8 - 1}: slot directory ({@code offset}, {@code length}
 *       pairs growing forward)</li>
 *   <li>Bytes {@code freeSpacePointer .. 4095}: variable-length record payloads growing backward</li>
 * </ul>
 *
 * <p>Deleted slots use canonical tombstones ({@code offset = 0}, {@code length = -1}). Active
 * {@code slotId}s are never renumbered during deletion, slot reuse, or compaction so external
 * {@link com.minidb.common.RID}s remain stable.
 *
 * <p>Callers must hold {@link Page#lockWrite()} for {@link #init(Page)} and all mutating methods,
 * and {@link Page#lockRead()} (or {@link Page#lockWrite()}) for {@link #open(Page)} and reads.
 */
public final class SlottedPage {

    public static final int HEADER_SIZE = 16;
    public static final int SLOT_SIZE = 8;

    private static final int NEXT_PAGE_ID_OFFSET = 0;
    private static final int PREV_PAGE_ID_OFFSET = 4;
    private static final int SLOT_COUNT_OFFSET = 8;
    private static final int FREE_SPACE_POINTER_OFFSET = 12;

    private static final int DELETED_OFFSET = 0;
    private static final int DELETED_LENGTH = -1;

    private final Page page;

    private SlottedPage(Page page) {
        this.page = Objects.requireNonNull(page, "page must not be null");
    }

    /**
     * Initializes a fresh slotted page header on {@code page} and marks it dirty.
     *
     * @param page target frame whose write lock is held by the caller
     * @return initialized {@link SlottedPage} view
     */
    public static SlottedPage init(Page page) {
        Objects.requireNonNull(page, "page must not be null");
        page.markDirty();
        ByteBuffer buf = page.asByteBuffer();
        buf.putInt(NEXT_PAGE_ID_OFFSET, Constants.INVALID_PAGE_ID);
        buf.putInt(PREV_PAGE_ID_OFFSET, Constants.INVALID_PAGE_ID);
        buf.putInt(SLOT_COUNT_OFFSET, 0);
        buf.putInt(FREE_SPACE_POINTER_OFFSET, Constants.PAGE_SIZE);
        return new SlottedPage(page);
    }

    /**
     * Attaches to an existing slotted page and validates its header and slot directory.
     *
     * @param page backing page frame
     * @return validated {@link SlottedPage} view
     * @throws IllegalStateException if the page header or any slot entry is corrupted
     */
    public static SlottedPage open(Page page) {
        Objects.requireNonNull(page, "page must not be null");
        SlottedPage slottedPage = new SlottedPage(page);
        slottedPage.validatePageIntegrity();
        return slottedPage;
    }

    public int getNextPageId() {
        return readInt(NEXT_PAGE_ID_OFFSET);
    }

    public void setNextPageId(int nextPageId) {
        validatePageIntegrity();
        page.markDirty();
        writeInt(NEXT_PAGE_ID_OFFSET, nextPageId);
    }

    public int getPrevPageId() {
        return readInt(PREV_PAGE_ID_OFFSET);
    }

    public void setPrevPageId(int prevPageId) {
        validatePageIntegrity();
        page.markDirty();
        writeInt(PREV_PAGE_ID_OFFSET, prevPageId);
    }

    public int getSlotCount() {
        return readInt(SLOT_COUNT_OFFSET);
    }

    public int getFreeSpacePointer() {
        return readInt(FREE_SPACE_POINTER_OFFSET);
    }

    /**
     * Returns contiguous free bytes currently between the slot directory and payload region.
     */
    public int getContiguousFreeSpace() {
        validatePageIntegrity();
        return getContiguousFreeSpaceInternal();
    }

    /**
     * Returns total usable bytes including both contiguous free space and dead payload gaps
     * reclaimable via compaction.
     */
    public int getTotalAvailableFreeSpace() {
        validatePageIntegrity();
        return getTotalAvailableFreeSpaceInternal();
    }

    /**
     * Inserts a variable-length record, reusing the first deleted slot if available or
     * compacting fragmented dead space if needed.
     *
     * @param data non-null, non-empty record payload
     * @return assigned {@code slotId}, or {@link Optional#empty()} if the page lacks space
     */
    public Optional<Integer> insertRecord(byte[] data) {
        validatePayload(data);
        validatePageIntegrity();

        int slotCount = getSlotCount();
        int reusableSlotId = findFirstDeletedSlot(slotCount);
        long neededBytes = reusableSlotId >= 0 ? data.length : (long) data.length + SLOT_SIZE;

        if (getContiguousFreeSpaceInternal() < neededBytes) {
            if (getTotalAvailableFreeSpaceInternal() < neededBytes) {
                return Optional.empty();
            }
            page.markDirty();
            compactInternal();
        } else {
            page.markDirty();
        }

        int newOffset = getFreeSpacePointerInternal() - data.length;
        System.arraycopy(data, 0, page.getData(), newOffset, data.length);
        writeInt(FREE_SPACE_POINTER_OFFSET, newOffset);

        int assignedSlotId;
        if (reusableSlotId >= 0) {
            assignedSlotId = reusableSlotId;
        } else {
            assignedSlotId = slotCount;
            writeInt(SLOT_COUNT_OFFSET, slotCount + 1);
        }
        writeSlot(assignedSlotId, newOffset, data.length);
        return Optional.of(assignedSlotId);
    }

    /**
     * Reads the record stored at {@code slotId}.
     *
     * @param slotId zero-based slot index in {@code [0, getSlotCount())}
     * @return copy of record bytes, or {@link Optional#empty()} if the slot is deleted
     * @throws IllegalArgumentException if {@code slotId} is out of bounds
     */
    public Optional<byte[]> getRecord(int slotId) {
        validatePageIntegrity();
        validateSlotId(slotId);

        int length = getSlotLength(slotId);
        if (length == DELETED_LENGTH) {
            return Optional.empty();
        }
        int offset = getSlotOffset(slotId);
        return Optional.of(Arrays.copyOfRange(page.getData(), offset, offset + length));
    }

    /**
     * Marks {@code slotId} as deleted using a canonical tombstone ({@code offset = 0, length = -1}).
     *
     * @param slotId zero-based slot index in {@code [0, getSlotCount())}
     * @return {@code true} if an active record was deleted, {@code false} if already deleted
     */
    public boolean deleteRecord(int slotId) {
        validatePageIntegrity();
        validateSlotId(slotId);

        if (getSlotLength(slotId) == DELETED_LENGTH) {
            return false;
        }
        page.markDirty();
        writeSlot(slotId, DELETED_OFFSET, DELETED_LENGTH);
        return true;
    }

    /**
     * Updates the active record at {@code slotId} with {@code newData}, preserving {@code slotId}.
     * If insufficient space exists even after reclaiming dead bytes, returns {@code false} without
     * modifying or corrupting the original record.
     *
     * @param slotId  active slot index in {@code [0, getSlotCount())}
     * @param newData non-null, non-empty replacement payload
     * @return {@code true} if updated, {@code false} if insufficient space remains on this page
     */
    public boolean updateRecord(int slotId, byte[] newData) {
        validatePayload(newData);
        validatePageIntegrity();
        validateSlotId(slotId);

        int oldLength = getSlotLength(slotId);
        if (oldLength == DELETED_LENGTH) {
            throw new IllegalArgumentException("Cannot update deleted slot " + slotId);
        }
        int oldOffset = getSlotOffset(slotId);

        if (newData.length <= oldLength) {
            page.markDirty();
            System.arraycopy(newData, 0, page.getData(), oldOffset, newData.length);
            writeSlot(slotId, oldOffset, newData.length);
            return true;
        }

        if (getContiguousFreeSpaceInternal() >= newData.length) {
            page.markDirty();
            int newOffset = getFreeSpacePointerInternal() - newData.length;
            System.arraycopy(newData, 0, page.getData(), newOffset, newData.length);
            writeInt(FREE_SPACE_POINTER_OFFSET, newOffset);
            writeSlot(slotId, newOffset, newData.length);
            return true;
        }

        long availableIfReplaced = (long) getTotalAvailableFreeSpaceInternal() + oldLength;
        if (availableIfReplaced < newData.length) {
            return false;
        }

        // Enforce write-lock ownership before staging replacement compaction.
        page.markDirty();
        compactWithUpdatedRecord(slotId, newData);
        return true;
    }

    /**
     * Compacts active records toward the end of the page using a temporary buffer, preserving
     * all active {@code slotId}s and reclaiming dead gaps.
     */
    public void compact() {
        validatePageIntegrity();
        page.markDirty();
        compactInternal();
    }

    private void compactInternal() {
        byte[] src = page.getData();
        byte[] temp = new byte[Constants.PAGE_SIZE];
        int slotCount = getSlotCount();
        int headerAndDirBytes = HEADER_SIZE + slotCount * SLOT_SIZE;
        System.arraycopy(src, 0, temp, 0, headerAndDirBytes);

        ByteBuffer tempBuf = ByteBuffer.wrap(temp).order(ByteOrder.LITTLE_ENDIAN);
        int writePos = Constants.PAGE_SIZE;

        for (int slotId = 0; slotId < slotCount; slotId++) {
            int length = getSlotLength(slotId);
            if (length == DELETED_LENGTH) {
                continue;
            }
            int offset = getSlotOffset(slotId);
            writePos -= length;
            System.arraycopy(src, offset, temp, writePos, length);
            tempBuf.putInt(slotOffsetField(slotId), writePos);
        }

        tempBuf.putInt(FREE_SPACE_POINTER_OFFSET, writePos);
        System.arraycopy(temp, 0, src, 0, Constants.PAGE_SIZE);
    }

    private void compactWithUpdatedRecord(int targetSlotId, byte[] newData) {
        byte[] src = page.getData();
        byte[] temp = new byte[Constants.PAGE_SIZE];
        int slotCount = getSlotCount();
        int headerAndDirBytes = HEADER_SIZE + slotCount * SLOT_SIZE;
        System.arraycopy(src, 0, temp, 0, headerAndDirBytes);

        ByteBuffer tempBuf = ByteBuffer.wrap(temp).order(ByteOrder.LITTLE_ENDIAN);
        int writePos = Constants.PAGE_SIZE;

        for (int slotId = 0; slotId < slotCount; slotId++) {
            if (slotId == targetSlotId) {
                continue;
            }
            int length = getSlotLength(slotId);
            if (length == DELETED_LENGTH) {
                continue;
            }
            int offset = getSlotOffset(slotId);
            writePos -= length;
            System.arraycopy(src, offset, temp, writePos, length);
            tempBuf.putInt(slotOffsetField(slotId), writePos);
        }

        writePos -= newData.length;
        System.arraycopy(newData, 0, temp, writePos, newData.length);
        tempBuf.putInt(slotOffsetField(targetSlotId), writePos);
        tempBuf.putInt(slotLengthField(targetSlotId), newData.length);
        tempBuf.putInt(FREE_SPACE_POINTER_OFFSET, writePos);

        System.arraycopy(temp, 0, src, 0, Constants.PAGE_SIZE);
    }

    private void validatePageIntegrity() {
        int slotCount = getSlotCount();
        if (slotCount < 0) {
            throw new IllegalStateException("Corrupted slotted page: negative slotCount " + slotCount);
        }

        long headerAndDirEnd = HEADER_SIZE + (long) slotCount * SLOT_SIZE;
        int freeSpacePointer = getFreeSpacePointerInternal();
        if (freeSpacePointer < headerAndDirEnd || freeSpacePointer > Constants.PAGE_SIZE) {
            throw new IllegalStateException(
                    "Corrupted slotted page: freeSpacePointer=" + freeSpacePointer
                            + ", headerAndDirEnd=" + headerAndDirEnd
            );
        }

        int[][] activeIntervals = new int[slotCount][];
        int activeCount = 0;

        for (int slotId = 0; slotId < slotCount; slotId++) {
            int offset = getSlotOffset(slotId);
            int length = getSlotLength(slotId);

            if (length == DELETED_LENGTH) {
                if (offset != DELETED_OFFSET) {
                    throw new IllegalStateException(
                            "Corrupted tombstone in slot " + slotId + ": offset=" + offset
                    );
                }
            } else if (length > 0) {
                if (offset < freeSpacePointer || (long) offset + length > Constants.PAGE_SIZE) {
                    throw new IllegalStateException(
                            "Corrupted slot " + slotId + ": offset=" + offset
                                    + ", length=" + length + ", freeSpacePointer=" + freeSpacePointer
                    );
                }
                activeIntervals[activeCount++] = new int[]{offset, length};
            } else {
                throw new IllegalStateException(
                        "Corrupted slot " + slotId + ": invalid length=" + length
                );
            }
        }

        if (activeCount > 1) {
            Arrays.sort(activeIntervals, 0, activeCount, Comparator.comparingInt(interval -> interval[0]));
            for (int i = 0; i < activeCount - 1; i++) {
                int currentEnd = activeIntervals[i][0] + activeIntervals[i][1];
                int nextStart = activeIntervals[i + 1][0];
                if (currentEnd > nextStart) {
                    throw new IllegalStateException(
                            "Corrupted slotted page: overlapping active payloads at offset " + nextStart
                    );
                }
            }
        }
    }

    private int findFirstDeletedSlot(int slotCount) {
        for (int slotId = 0; slotId < slotCount; slotId++) {
            if (getSlotLength(slotId) == DELETED_LENGTH) {
                return slotId;
            }
        }
        return -1;
    }

    private int getContiguousFreeSpaceInternal() {
        return getFreeSpacePointerInternal() - (HEADER_SIZE + getSlotCount() * SLOT_SIZE);
    }

    private int getTotalAvailableFreeSpaceInternal() {
        int slotCount = getSlotCount();
        int activePayloadBytes = 0;
        for (int slotId = 0; slotId < slotCount; slotId++) {
            int length = getSlotLength(slotId);
            if (length > 0) {
                activePayloadBytes += length;
            }
        }
        int allocatedRegionBytes = Constants.PAGE_SIZE - getFreeSpacePointerInternal();
        int deadPayloadBytes = allocatedRegionBytes - activePayloadBytes;
        return getContiguousFreeSpaceInternal() + deadPayloadBytes;
    }

    private int getFreeSpacePointerInternal() {
        return readInt(FREE_SPACE_POINTER_OFFSET);
    }

    private int getSlotOffset(int slotId) {
        return readInt(slotOffsetField(slotId));
    }

    private int getSlotLength(int slotId) {
        return readInt(slotLengthField(slotId));
    }

    private void writeSlot(int slotId, int offset, int length) {
        ByteBuffer buf = page.asByteBuffer();
        buf.putInt(slotOffsetField(slotId), offset);
        buf.putInt(slotLengthField(slotId), length);
    }

    private int readInt(int byteOffset) {
        return page.asByteBuffer().getInt(byteOffset);
    }

    private void writeInt(int byteOffset, int value) {
        page.asByteBuffer().putInt(byteOffset, value);
    }

    private static int slotOffsetField(int slotId) {
        return HEADER_SIZE + slotId * SLOT_SIZE;
    }

    private static int slotLengthField(int slotId) {
        return HEADER_SIZE + slotId * SLOT_SIZE + 4;
    }

    private void validateSlotId(int slotId) {
        int slotCount = getSlotCount();
        if (slotId < 0 || slotId >= slotCount) {
            throw new IllegalArgumentException(
                    "Invalid slotId " + slotId + "; slotCount is " + slotCount
            );
        }
    }

    private static void validatePayload(byte[] data) {
        if (data == null || data.length == 0) {
            throw new IllegalArgumentException("Record payload must be non-null and non-empty");
        }
    }
}
