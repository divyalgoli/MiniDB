package com.minidb.gui.session;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Thread-safe bounded in-memory history store for SQL commands submitted in MiniDB Studio.
 */
public final class QueryHistoryStore {

    public static final int DEFAULT_MAX_ENTRIES = 500;

    public record HistoryEntry(int number, String sql, Instant executedAt, boolean success) {
        public HistoryEntry {
            if (number < 1) {
                throw new IllegalArgumentException("number must be >= 1, got " + number);
            }
            Objects.requireNonNull(sql, "sql must not be null");
            Objects.requireNonNull(executedAt, "executedAt must not be null");
        }
    }

    private final int maxEntries;
    private final ArrayDeque<HistoryEntry> entries = new ArrayDeque<>();
    private int nextEntryNumber = 1;

    public QueryHistoryStore() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public QueryHistoryStore(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be > 0, got " + maxEntries);
        }
        this.maxEntries = maxEntries;
    }

    public synchronized Optional<HistoryEntry> record(String sql, boolean success) {
        if (sql == null || sql.isBlank()) {
            return Optional.empty();
        }
        HistoryEntry entry = new HistoryEntry(nextEntryNumber++, sql.strip(), Instant.now(), success);
        entries.addLast(entry);
        if (entries.size() > maxEntries) {
            entries.removeFirst();
        }
        return Optional.of(entry);
    }

    public synchronized List<HistoryEntry> entries() {
        return List.copyOf(entries);
    }

    public synchronized Optional<HistoryEntry> recall(int number) {
        if (entries.isEmpty()) {
            return Optional.empty();
        }
        for (HistoryEntry entry : entries) {
            if (entry.number() == number) {
                return Optional.of(entry);
            }
        }
        return Optional.empty();
    }

    public synchronized Optional<HistoryEntry> latest() {
        return Optional.ofNullable(entries.peekLast());
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized int maxEntries() {
        return maxEntries;
    }

    public synchronized void clear() {
        entries.clear();
    }
}
