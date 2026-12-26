package com.minidb.tx;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Runtime state handle for a thread-owned database transaction.
 */
public final class Transaction {

    private record NamedSavepoint(String key, long lsn) {
    }

    private final TransactionId id;
    private final long ownerThreadId;
    private final boolean explicit;
    private final long beginLSN;
    private final Set<Integer> touchedTableIds = new LinkedHashSet<>();
    private final Set<Integer> claimedPages = new LinkedHashSet<>();
    private final Set<Integer> tablesMarkedInconsistentBySelf = new LinkedHashSet<>();
    private final List<NamedSavepoint> savepoints = new ArrayList<>();

    private volatile TransactionState state;
    private volatile long lastLSN;
    private volatile boolean causedManagerFailStop;

    Transaction(TransactionId id, long ownerThreadId, boolean explicit, long beginLSN) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        LogSequenceNumber.requireValid(beginLSN, "beginLSN");
        this.ownerThreadId = ownerThreadId;
        this.explicit = explicit;
        this.beginLSN = beginLSN;
        this.lastLSN = beginLSN;
        this.state = TransactionState.ACTIVE;
    }

    public TransactionId getId() {
        return id;
    }

    public long getOwnerThreadId() {
        return ownerThreadId;
    }

    public boolean isExplicit() {
        return explicit;
    }

    public TransactionState getState() {
        return state;
    }

    public long getBeginLSN() {
        return beginLSN;
    }

    public long getLastLSN() {
        return lastLSN;
    }

    public Set<Integer> getTouchedTableIds() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(touchedTableIds));
    }

    public Set<Integer> getClaimedPages() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(claimedPages));
    }

    public Set<Integer> getTablesMarkedInconsistentBySelf() {
        return Collections.unmodifiableSet(new LinkedHashSet<>(tablesMarkedInconsistentBySelf));
    }

    public boolean didCauseManagerFailStop() {
        return causedManagerFailStop;
    }

    public void recordTouchedTable(int tableId) {
        if (tableId < 1) {
            throw new IllegalArgumentException("tableId must be >= 1, got " + tableId);
        }
        touchedTableIds.add(tableId);
    }

    public void recordClaimedPage(int pageId) {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        claimedPages.add(pageId);
    }

    public void recordCausedTableInconsistency(int tableId) {
        if (tableId < 1) {
            throw new IllegalArgumentException("tableId must be >= 1, got " + tableId);
        }
        tablesMarkedInconsistentBySelf.add(tableId);
    }

    public void recordCausedManagerFailStop() {
        this.causedManagerFailStop = true;
    }

    public void createSavepoint(String name) {
        String key = normalizeSavepointName(name);
        savepoints.removeIf(sp -> sp.key().equals(key));
        savepoints.add(new NamedSavepoint(key, this.lastLSN));
    }

    public long getSavepointLsn(String name) {
        int idx = findSavepointIndex(name);
        return savepoints.get(idx).lsn();
    }

    public void retainSavepointsThrough(String name) {
        int idx = findSavepointIndex(name);
        if (idx + 1 < savepoints.size()) {
            savepoints.subList(idx + 1, savepoints.size()).clear();
        }
    }

    public void releaseSavepoint(String name) {
        int idx = findSavepointIndex(name);
        savepoints.subList(idx, savepoints.size()).clear();
    }

    void retainSavepointsUpToLsn(long targetLSN) {
        savepoints.removeIf(sp -> sp.lsn() > targetLSN);
    }

    private int findSavepointIndex(String name) {
        String key = normalizeSavepointName(name);
        for (int i = savepoints.size() - 1; i >= 0; i--) {
            if (savepoints.get(i).key().equals(key)) {
                return i;
            }
        }
        throw new TransactionException("Unknown savepoint: " + name);
    }

    private static String normalizeSavepointName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Savepoint name must not be null or blank");
        }
        return name.toLowerCase(Locale.ROOT);
    }

    void setState(TransactionState state) {
        this.state = Objects.requireNonNull(state, "state must not be null");
    }

    void setLastLSN(long lastLSN) {
        LogSequenceNumber.requireValid(lastLSN, "lastLSN");
        this.lastLSN = lastLSN;
    }
}
