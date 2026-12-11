package com.minidb.index;

import com.minidb.catalog.Catalog;
import com.minidb.catalog.Column;
import com.minidb.catalog.DataType;
import com.minidb.catalog.TableHeap;
import com.minidb.catalog.TableInfo;
import com.minidb.catalog.TableIterator;
import com.minidb.catalog.TableRecord;
import com.minidb.catalog.Tuple;
import com.minidb.catalog.Value;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Coordinates B+Tree index creation, persistence, reopen verification, DML maintenance,
 * and fail-stop consistency checks over {@link Catalog}.
 *
 * <p><strong>Lock hierarchy:</strong> {@code Catalog.catalogLock -> Table statementLock ->
 * BPlusTree.treeLock -> TableHeap.tableLock -> BufferPoolManager.poolLock -> Page.latch -> DiskManager}.
 */
public final class IndexManager {

    @FunctionalInterface
    public interface MaintenanceHook {
        void beforeIndexMutation(int tableId, String operation) throws IOException;
    }

    private final Catalog catalog;
    private final BufferPoolManager bpm;
    private final DiskManager diskManager;
    private final PageOwnership pageOwnership;

    private final Map<String, IndexInfo> indexesByName = new ConcurrentHashMap<>();
    private final Map<Integer, CopyOnWriteArrayList<IndexInfo>> indexesByTableId = new ConcurrentHashMap<>();
    private final Set<Integer> inconsistentTables = ConcurrentHashMap.newKeySet();

    private TableHeap indexCatalogHeap;
    private int nextIndexId;
    private int indexCount;
    private volatile boolean unusable;
    private volatile MaintenanceHook maintenanceHook = (tableId, op) -> { };

    private IndexManager(
            Catalog catalog,
            TableHeap indexCatalogHeap,
            int nextIndexId,
            int indexCount
    ) {
        this.catalog = catalog;
        this.bpm = catalog.getBufferPoolManager();
        this.diskManager = catalog.getDiskManager();
        this.pageOwnership = catalog.getPageOwnership();
        this.indexCatalogHeap = indexCatalogHeap;
        this.nextIndexId = nextIndexId;
        this.indexCount = indexCount;
        this.unusable = false;
    }

    /**
     * Opens existing index definitions from {@link Catalog} (if any) and validates both
     * structural page ownership/tree invariants and logical consistency against {@link TableHeap}.
     */
    public static IndexManager open(Catalog catalog) throws IOException {
        Objects.requireNonNull(catalog, "catalog must not be null");
        return catalog.withCatalogLock(() -> loadInternal(catalog));
    }

    private static IndexManager loadInternal(Catalog catalog) throws IOException {
        Catalog.IndexHeaderState header = catalog.getIndexHeaderState();
        if (header.indexCatalogHeapFirstPageId() == 0) {
            return new IndexManager(catalog, null, 1, 0);
        }

        BufferPoolManager bpm = catalog.getBufferPoolManager();
        PageOwnership ownership = catalog.getPageOwnership();
        TableHeap indexCatHeap = TableHeap.open(
                bpm,
                IndexMetadata.INDEX_CATALOG_SCHEMA,
                header.indexCatalogHeapFirstPageId(),
                ownership
        );

        IndexManager manager = new IndexManager(
                catalog,
                indexCatHeap,
                header.nextIndexId(),
                header.indexCount()
        );

        List<TableRecord> records = indexCatHeap.scanAll();
        Set<Integer> seenIds = new HashSet<>();

        for (TableRecord rec : records) {
            IndexMetadata meta = IndexMetadata.fromCatalogTuple(rec.tuple());
            if (meta.indexId() >= header.nextIndexId()) {
                throw new IllegalStateException(
                        "Index catalog inconsistency: indexId " + meta.indexId()
                                + " >= header nextIndexId " + header.nextIndexId()
                );
            }
            if (!seenIds.add(meta.indexId())) {
                throw new IllegalStateException("Corrupted index catalog: duplicate indexId " + meta.indexId());
            }
            String normalizedName = normalize(meta.indexName());
            if (manager.indexesByName.containsKey(normalizedName)) {
                throw new IllegalStateException(
                        "Corrupted index catalog: duplicate indexName '" + meta.indexName() + "'"
                );
            }

            TableInfo table = catalog.getTable(meta.tableId())
                    .orElseThrow(() -> new IllegalStateException(
                            "Corrupted index catalog: missing tableId " + meta.tableId()
                    ));
            if (meta.columnIndex() >= table.schema().getColumnCount()) {
                throw new IllegalStateException(
                        "Corrupted index catalog: invalid columnIndex " + meta.columnIndex()
                );
            }
            Column col = table.schema().getColumn(meta.columnIndex());
            if (col.type() != meta.keyType()) {
                throw new IllegalStateException("Corrupted index catalog: keyType mismatch for " + meta.indexName());
            }
            if (col.type() == DataType.VARCHAR && col.maxLength() > IndexKey.MAX_INDEX_KEY_BYTES) {
                throw new IllegalStateException("Corrupted index catalog: VARCHAR column exceeds max index key size");
            }

            // Use a holder array so the root-change listener updates the final IndexInfo cleanly.
            IndexInfo[] infoHolder = new IndexInfo[1];
            BPlusTree tree = BPlusTree.open(
                    bpm,
                    meta.keyType(),
                    meta.rootPageId(),
                    ownership,
                    newRootId -> manager.persistRootUpdate(infoHolder[0], newRootId)
            );
            IndexInfo info = new IndexInfo(meta, rec.rid(), tree);
            infoHolder[0] = info;

            manager.indexesByName.put(normalizedName, info);
            manager.indexesByTableId
                    .computeIfAbsent(meta.tableId(), k -> new CopyOnWriteArrayList<>())
                    .add(info);
        }

        if (manager.indexesByName.size() != header.indexCount()) {
            throw new IllegalStateException(
                    "Index catalog header inconsistency: header indexCount=" + header.indexCount()
                            + ", loaded records=" + manager.indexesByName.size()
            );
        }

        // Verify logical consistency between every persisted index and its owning TableHeap.
        for (Map.Entry<Integer, CopyOnWriteArrayList<IndexInfo>> entry : manager.indexesByTableId.entrySet()) {
            TableInfo table = catalog.getTable(entry.getKey()).orElseThrow();
            verifyTableIndexesConsistent(table, entry.getValue());
        }

        return manager;
    }

    /**
     * Creates a new B+Tree index, backfills existing table rows, persists index metadata,
     * and only then makes the index visible to queries and the optimizer.
     */
    public IndexInfo createIndex(String indexName, String tableName, int columnIndex) throws IOException {
        if (indexName == null || indexName.isBlank()) {
            throw new IllegalArgumentException("Index name must not be null or blank");
        }
        if (tableName == null || tableName.isBlank()) {
            throw new IllegalArgumentException("Table name must not be null or blank");
        }

        return catalog.withCatalogLock(() -> createIndexLocked(indexName, tableName, columnIndex));
    }

    private IndexInfo createIndexLocked(String indexName, String tableName, int columnIndex) throws IOException {
        ensureUsable();

        String normalizedIdx = normalize(indexName);
        if (indexesByName.containsKey(normalizedIdx)) {
            throw new IllegalArgumentException("Index already exists: " + indexName);
        }
        if (nextIndexId == Integer.MAX_VALUE) {
            throw new IllegalStateException("Maximum index ID limit reached");
        }

        TableInfo table = catalog.getTable(tableName)
                .orElseThrow(() -> new IllegalArgumentException("Unknown table: " + tableName));
        ensureTableConsistent(table.tableId());

        if (columnIndex < 0 || columnIndex >= table.schema().getColumnCount()) {
            throw new IllegalArgumentException("Invalid columnIndex " + columnIndex + " for table " + tableName);
        }
        Column col = table.schema().getColumn(columnIndex);
        if (col.type() == DataType.VARCHAR && col.maxLength() > IndexKey.MAX_INDEX_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "Cannot index VARCHAR(" + col.maxLength() + "): exceeds MAX_INDEX_KEY_BYTES ("
                            + IndexKey.MAX_INDEX_KEY_BYTES + ")"
            );
        }

        List<IndexInfo> existingOnTable = indexesByTableId.get(table.tableId());
        if (existingOnTable != null) {
            for (IndexInfo existing : existingOnTable) {
                if (existing.columnIndex() == columnIndex) {
                    throw new IllegalArgumentException(
                            "An index already exists on " + table.name() + "(" + col.name() + ")"
                    );
                }
            }
        }

        // Pre-validate index metadata tuple shape before allocating any pages.
        new IndexMetadata(nextIndexId, indexName, table.tableId(), columnIndex, col.type(), 1).toCatalogTuple();

        ReentrantReadWriteLock tableLock = catalog.getTableStatementLock(table.tableId());
        tableLock.writeLock().lock();
        try {
            // 1. Lazily initialize indexCatalogHeap if this is the first index in the database.
            if (indexCatalogHeap == null) {
                TableHeap createdCatHeap = TableHeap.create(bpm, IndexMetadata.INDEX_CATALOG_SCHEMA, pageOwnership);
                bpm.flushAllPages();
                diskManager.flush();
                catalog.updateIndexHeaderState(1, createdCatHeap.getFirstPageId(), 0);
                this.indexCatalogHeap = createdCatHeap;
                this.nextIndexId = 1;
                this.indexCount = 0;
            }

            // 2. Create and backfill B+Tree BEFORE publishing metadata in indexCatalogHeap or Page 0.
            IndexInfo[] infoHolder = new IndexInfo[1];
            BPlusTree tree = BPlusTree.create(
                    bpm,
                    col.type(),
                    pageOwnership,
                    newRootId -> {
                        if (infoHolder[0] != null) {
                            persistRootUpdate(infoHolder[0], newRootId);
                        }
                    }
            );

            try {
                TableIterator it = table.tableHeap().iterator();
                while (it.hasNext()) {
                    TableRecord rec = it.next();
                    Optional<IndexKey> keyOpt = extractIndexKey(rec.tuple(), columnIndex);
                    if (keyOpt.isPresent()) {
                        tree.insert(keyOpt.get(), rec.rid());
                    }
                }
            } catch (IOException | RuntimeException | Error ex) {
                if (ex instanceof UncheckedIOException uio) {
                    tree.abortAndReleasePages();
                    throw uio.getCause();
                }
                tree.abortAndReleasePages();
                throw ex;
            }

            // 3. Persist IndexMetadata and update Page 0. Failure after insert triggers fail-stop.
            IndexMetadata meta = new IndexMetadata(
                    nextIndexId, indexName, table.tableId(), columnIndex, col.type(), tree.getRootPageId()
            );
            RID metaRid = indexCatalogHeap.insertTuple(meta.toCatalogTuple());

            try {
                bpm.flushAllPages();
                diskManager.flush();
                catalog.updateIndexHeaderState(nextIndexId + 1, indexCatalogHeap.getFirstPageId(), indexCount + 1);
                maintenanceHook.beforeIndexMutation(table.tableId(), "CREATE_INDEX_PUBLISH");
            } catch (IOException | RuntimeException ex) {
                this.unusable = true;
                catalog.markUnusable();
                throw ex;
            }

            // 4. Publish in memory only after disk persistence succeeds.
            IndexInfo info = new IndexInfo(meta, metaRid, tree);
            infoHolder[0] = info;
            indexesByName.put(normalizedIdx, info);
            indexesByTableId.computeIfAbsent(table.tableId(), k -> new CopyOnWriteArrayList<>()).add(info);
            nextIndexId++;
            indexCount++;
            return info;
        } finally {
            tableLock.writeLock().unlock();
        }
    }

    public Optional<IndexInfo> getIndex(String indexName) {
        if (indexName == null || indexName.isBlank()) {
            throw new IllegalArgumentException("Index name must not be null or blank");
        }
        return Optional.ofNullable(indexesByName.get(normalize(indexName)));
    }

    /**
     * Returns usable indexes for {@code tableId}, failing fast if the table's indexes are
     * in an inconsistent fail-stop state.
     */
    public List<IndexInfo> getUsableIndexesForTable(int tableId) {
        ensureTableConsistent(tableId);
        List<IndexInfo> list = indexesByTableId.get(tableId);
        if (list == null || list.isEmpty()) {
            return List.of();
        }
        List<IndexInfo> result = new ArrayList<>(list.size());
        for (IndexInfo info : list) {
            if (!info.isUsable()) {
                throw new IllegalStateException(
                        "Index '" + info.name() + "' is in an inconsistent fail-stop state"
                );
            }
            result.add(info);
        }
        return List.copyOf(result);
    }

    public void ensureTableConsistent(int tableId) {
        if (unusable) {
            throw new IllegalStateException("IndexManager is in an unusable fail-stop state");
        }
        if (inconsistentTables.contains(tableId)) {
            throw new IllegalStateException(
                    "Table (id=" + tableId + ") has inconsistent indexes after a partial maintenance failure"
            );
        }
    }

    /**
     * Maintains all indexes for a newly inserted tuple. Caller must hold the table write lock.
     */
    public void onInsert(int tableId, RID rid, Tuple tuple) throws IOException {
        List<IndexInfo> indexes = getUsableIndexesForTable(tableId);
        if (indexes.isEmpty()) {
            return;
        }
        try {
            maintenanceHook.beforeIndexMutation(tableId, "INSERT");
            for (IndexInfo info : indexes) {
                Optional<IndexKey> key = extractIndexKey(tuple, info.columnIndex());
                if (key.isPresent()) {
                    info.tree().insert(key.get(), rid);
                }
            }
        } catch (IOException | RuntimeException ex) {
            markTableIndexesUnusable(tableId);
            throw ex;
        }
    }

    /**
     * Maintains all indexes for an updated tuple (removing old key/RID, inserting new key/RID).
     * Caller must hold the table write lock.
     */
    public void onUpdate(int tableId, RID oldRid, Tuple oldTuple, RID newRid, Tuple newTuple) throws IOException {
        List<IndexInfo> indexes = getUsableIndexesForTable(tableId);
        if (indexes.isEmpty()) {
            return;
        }
        try {
            maintenanceHook.beforeIndexMutation(tableId, "UPDATE");
            for (IndexInfo info : indexes) {
                Optional<IndexKey> oldKey = extractIndexKey(oldTuple, info.columnIndex());
                Optional<IndexKey> newKey = extractIndexKey(newTuple, info.columnIndex());
                if (oldKey.isPresent()) {
                    boolean deleted = info.tree().delete(oldKey.get(), oldRid);
                    if (!deleted) {
                        throw new IllegalStateException(
                                "Logical index inconsistency during UPDATE: missing entry for index '"
                                        + info.name() + "', key=" + oldKey.get() + ", rid=" + oldRid
                        );
                    }
                }
                if (newKey.isPresent()) {
                    info.tree().insert(newKey.get(), newRid);
                }
            }
        } catch (IOException | RuntimeException ex) {
            markTableIndexesUnusable(tableId);
            throw ex;
        }
    }

    /**
     * Maintains all indexes for a deleted tuple. Caller must hold the table write lock.
     */
    public void onDelete(int tableId, RID rid, Tuple oldTuple) throws IOException {
        List<IndexInfo> indexes = getUsableIndexesForTable(tableId);
        if (indexes.isEmpty()) {
            return;
        }
        try {
            maintenanceHook.beforeIndexMutation(tableId, "DELETE");
            for (IndexInfo info : indexes) {
                Optional<IndexKey> oldKey = extractIndexKey(oldTuple, info.columnIndex());
                if (oldKey.isPresent()) {
                    boolean deleted = info.tree().delete(oldKey.get(), rid);
                    if (!deleted) {
                        throw new IllegalStateException(
                                "Logical index inconsistency during DELETE: missing entry for index '"
                                        + info.name() + "', key=" + oldKey.get() + ", rid=" + rid
                        );
                    }
                }
            }
        } catch (IOException | RuntimeException ex) {
            markTableIndexesUnusable(tableId);
            throw ex;
        }
    }

    public boolean isUnusable() {
        return unusable;
    }

    public boolean isTableInconsistent(int tableId) {
        return inconsistentTables.contains(tableId);
    }

    public void setMaintenanceHook(MaintenanceHook hook) {
        this.maintenanceHook = Objects.requireNonNull(hook, "hook must not be null");
    }

    private void markTableIndexesUnusable(int tableId) {
        inconsistentTables.add(tableId);
        List<IndexInfo> indexes = indexesByTableId.get(tableId);
        if (indexes != null) {
            for (IndexInfo info : indexes) {
                info.markUnusable();
            }
        }
    }

    private void persistRootUpdate(IndexInfo info, int newRootPageId) throws IOException {
        IndexMetadata updated = info.metadata().withRootPageId(newRootPageId);
        RID updatedRid = indexCatalogHeap.updateTuple(info.catalogRid(), updated.toCatalogTuple());
        if (!updatedRid.equals(info.catalogRid())) {
            throw new IllegalStateException("Unexpected relocation updating fixed-size index catalog row");
        }
        info.updateRootPageId(newRootPageId);
    }

    private static void verifyTableIndexesConsistent(TableInfo table, List<IndexInfo> indexes) throws IOException {
        List<TableRecord> tableRecords = table.tableHeap().scanAll();
        Map<Integer, List<IndexEntry>> expectedByIndex = new HashMap<>(indexes.size() * 2);
        for (IndexInfo info : indexes) {
            expectedByIndex.put(info.indexId(), new ArrayList<>());
        }

        for (TableRecord rec : tableRecords) {
            for (IndexInfo info : indexes) {
                Optional<IndexKey> key = extractIndexKey(rec.tuple(), info.columnIndex());
                if (key.isPresent()) {
                    expectedByIndex.get(info.indexId()).add(new IndexEntry(key.get(), rec.rid()));
                }
            }
        }

        for (IndexInfo info : indexes) {
            List<IndexEntry> expected = expectedByIndex.get(info.indexId());
            Collections.sort(expected);
            List<IndexEntry> actual = info.tree().scanAllEntries();
            if (!expected.equals(actual)) {
                throw new IllegalStateException(
                        "Logical index inconsistency detected on reopen for index '" + info.name()
                                + "' on table '" + table.name() + "'"
                );
            }
        }
    }

    public static Optional<IndexKey> extractIndexKey(Tuple tuple, int columnIndex) {
        Value val = tuple.getValue(columnIndex);
        if (val.isNull()) {
            return Optional.empty();
        }
        if (val.getType() == DataType.DOUBLE && Double.isNaN(val.asDouble())) {
            return Optional.empty();
        }
        return Optional.of(IndexKey.of(val));
    }

    private void ensureUsable() {
        if (unusable) {
            throw new IllegalStateException("IndexManager is in an unusable fail-stop state");
        }
    }

    private static String normalize(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
