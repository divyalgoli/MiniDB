package com.minidb.gui.session;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueryHistoryStoreTest {

    @Test
    void rejectsInvalidCapacityAndIgnoresBlankEntries() {
        assertThrows(IllegalArgumentException.class, () -> new QueryHistoryStore(0));
        assertThrows(IllegalArgumentException.class, () -> new QueryHistoryStore(-5));

        QueryHistoryStore store = new QueryHistoryStore(5);
        assertTrue(store.record(null, true).isEmpty());
        assertTrue(store.record("   \n\t ", false).isEmpty());
        assertEquals(0, store.size());
        assertTrue(store.latest().isEmpty());
    }

    @Test
    void enforcesBoundOrderingRecallAndClear() {
        QueryHistoryStore store = new QueryHistoryStore(3);
        var e1 = store.record("  SELECT 1 FROM a;  ", true).orElseThrow();
        var e2 = store.record("INSERT INTO a VALUES (1);", true).orElseThrow();
        var e3 = store.record("SELECT bad FROM a;", false).orElseThrow();
        var e4 = store.record("DELETE FROM a;", true).orElseThrow();

        assertEquals(1, e1.number());
        assertEquals("SELECT 1 FROM a;", e1.sql());
        assertEquals(3, store.size());

        // Oldest entry (1) evicted while entries 2..4 keep original numbers and order.
        List<QueryHistoryStore.HistoryEntry> entries = store.entries();
        assertEquals(List.of(2, 3, 4), entries.stream().map(QueryHistoryStore.HistoryEntry::number).toList());
        assertTrue(store.recall(1).isEmpty());
        assertEquals(e2.sql(), store.recall(2).orElseThrow().sql());
        assertFalse(store.recall(3).orElseThrow().success());
        assertEquals(e4, store.latest().orElseThrow());

        // Returned list is immutable.
        assertThrows(UnsupportedOperationException.class, () -> entries.add(e1));

        store.clear();
        assertEquals(0, store.size());
        assertTrue(store.entries().isEmpty());
        assertTrue(store.recall(2).isEmpty());
        assertTrue(store.latest().isEmpty());

        // Monotonic numbering continues cleanly after clear.
        var e5 = store.record("BEGIN;", true).orElseThrow();
        assertEquals(5, e5.number());
    }
}
