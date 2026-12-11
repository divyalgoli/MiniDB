package com.minidb.storage;

import com.minidb.common.Constants;

import java.util.LinkedHashSet;

/**
 * Tracks unpinned buffer frame IDs eligible for eviction in Least Recently Used (LRU) order.
 *
 * <p>External synchronization (via {@link BufferPoolManager}'s pool lock) is expected when
 * accessed concurrently.
 */
public final class LruReplacer {

    private final int capacity;
    private final LinkedHashSet<Integer> evictableFrames;

    /**
     * Creates an LRU replacer for frame IDs in {@code [0, capacity)}.
     *
     * @param capacity total number of frames in the buffer pool (must be {@code > 0})
     */
    public LruReplacer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0, got " + capacity);
        }
        this.capacity = capacity;
        this.evictableFrames = new LinkedHashSet<>(capacity);
    }

    /**
     * Marks a frame as pinned (not eligible for eviction).
     *
     * @param frameId frame identifier in {@code [0, capacity)}
     */
    public void pin(int frameId) {
        validateFrameId(frameId);
        evictableFrames.remove(frameId);
    }

    /**
     * Marks a frame as unpinned and appends it to the MRU end if not already tracked.
     *
     * @param frameId frame identifier in {@code [0, capacity)}
     */
    public void unpin(int frameId) {
        validateFrameId(frameId);
        evictableFrames.add(frameId);
    }

    /**
     * Returns the least recently used frame ID without removing it, or
     * {@link Constants#INVALID_PAGE_ID} if no frames are evictable.
     */
    public int peekVictim() {
        return evictableFrames.isEmpty() ? Constants.INVALID_PAGE_ID : evictableFrames.getFirst();
    }

    /**
     * Removes and returns the least recently used frame ID, or
     * {@link Constants#INVALID_PAGE_ID} if no frames are evictable.
     */
    public int victim() {
        return evictableFrames.isEmpty() ? Constants.INVALID_PAGE_ID : evictableFrames.removeFirst();
    }

    /**
     * Returns the number of currently evictable frames.
     */
    public int size() {
        return evictableFrames.size();
    }

    private void validateFrameId(int frameId) {
        if (frameId < 0 || frameId >= capacity) {
            throw new IllegalArgumentException(
                    "Invalid frameId " + frameId + "; expected [0, " + capacity + ")"
            );
        }
    }
}
