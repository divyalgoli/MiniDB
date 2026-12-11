package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LruReplacerTest {

    @Test
    void evictsFramesInLeastRecentlyUsedOrder() {
        LruReplacer replacer = new LruReplacer(4);
        assertEquals(0, replacer.size());
        assertEquals(Constants.INVALID_PAGE_ID, replacer.peekVictim());
        assertEquals(Constants.INVALID_PAGE_ID, replacer.victim());

        replacer.unpin(0);
        replacer.unpin(1);
        replacer.unpin(2);
        replacer.unpin(3);
        assertEquals(4, replacer.size());

        assertEquals(0, replacer.peekVictim());
        assertEquals(0, replacer.victim());
        assertEquals(1, replacer.victim());
        assertEquals(2, replacer.size());

        // Pinning removes a frame; unpinning again places it at the MRU tail.
        replacer.pin(2);
        assertEquals(1, replacer.size());
        assertEquals(3, replacer.peekVictim());

        replacer.unpin(2);
        assertEquals(3, replacer.victim());
        assertEquals(2, replacer.victim());
        assertEquals(Constants.INVALID_PAGE_ID, replacer.victim());
        assertEquals(0, replacer.size());
    }

    @Test
    void redundantUnpinDoesNotDuplicateOrReorderExistingCandidate() {
        LruReplacer replacer = new LruReplacer(3);
        replacer.unpin(0);
        replacer.unpin(1);
        replacer.unpin(0); // Already unpinned; should remain at LRU head.

        assertEquals(2, replacer.size());
        assertEquals(0, replacer.victim());
        assertEquals(1, replacer.victim());
    }

    @Test
    void rejectsInvalidCapacitiesAndFrameIds() {
        assertThrows(IllegalArgumentException.class, () -> new LruReplacer(0));
        assertThrows(IllegalArgumentException.class, () -> new LruReplacer(-2));

        LruReplacer replacer = new LruReplacer(2);
        assertThrows(IllegalArgumentException.class, () -> replacer.pin(-1));
        assertThrows(IllegalArgumentException.class, () -> replacer.unpin(2));
    }
}
