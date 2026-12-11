package com.minidb.catalog;

import com.minidb.common.PageOwnership;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Persistent system catalog storing table definitions across database restarts using reserved
 * Page 0 for the catalog header and an internal {@link TableHeap} for {@link TableMetadata} rows.
 *
 * <p><strong>Lock ordering:</strong> {@code catalogLock -> TableHeap.tableLock ->
 * BufferPoolManager.poolLock -> Page.latch -> DiskManager}.
 *
 * <p><strong>Consistency note:</strong> Phase 3 does not provide WAL or crash recovery.
 * If {@link #createTable(String, Schema)} fails after persisting the catalog metadata record
 * (e.g., while updating Page 0), the catalog enters a fail-stop unusable state and rejects all
 * subsequent operations.
 */
public final class Catalog {

    public static final int CATALOG_META_PAGE_ID = 0;

    static final Schema CATALOG_SCHEMA = new Schema(List.of(
            Column.notNull("table_id", DataType.INT),
            Column.varchar("table_name", TableMetadata.MAX_TABLE_NAME_BYTES, false),
            Column.notNull("first_page_id", DataType.INT),
            Column.varchar("schema_b64", TableMetadata.MAX_SCHEMA_B64_BYTES, false)
    ));

    private static final int MAGIC = 0x4D494E49; // "MINI"
    private static final int FORMAT_VERSION = 1;

    public record IndexHeaderState(int nextIndexId, int indexCatalogHeapFirstPageId, int indexCount) {
    }

    @FunctionalInterface
    public interface CatalogAction<T> {
        T run() throws IOException;
    }

    private static final int MAGIC_OFFSET = 0;
    private static final int VERSION_OFFSET = 4;
    private static final int NEXT_TABLE_ID_OFFSET = 8;
    private static final int CATALOG_HEAP_FIRST_PAGE_OFFSET = 12;
    private static final int TABLE_COUNT_OFFSET = 16;
    private static final int NEXT_INDEX_ID_OFFSET = 20;
    private static final int INDEX_CATALOG_HEAP_FIRST_PAGE_OFFSET = 24;
    private static final int INDEX_COUNT_OFFSET = 28;

    private final BufferPoolManager bpm;
    private final DiskManager diskManager;
    private final PageOwnershipRegistry pageRegistry;
    private final TableHeap catalogHeap;
    private final Map<String, TableInfo> tablesByName = new LinkedHashMap<>();
    private final Map<Integer, TableInfo> tablesById = new HashMap<>();
    private final ConcurrentHashMap<Integer, ReentrantReadWriteLock> tableStatementLocks = new ConcurrentHashMap<>();
    private final ReentrantLock catalogLock = new ReentrantLock();

    private int nextTableId;
    private int tableCount;
    private IndexHeaderState indexHeaderState;
    private boolean unusable;

    private Catalog(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry pageRegistry,
            TableHeap catalogHeap,
            int nextTableId,
            int tableCount,
            IndexHeaderState indexHeaderState
    ) {
        this.bpm = bpm;
        this.diskManager = diskManager;
        this.pageRegistry = pageRegistry;
        this.catalogHeap = catalogHeap;
        this.nextTableId = nextTableId;
        this.tableCount = tableCount;
        this.indexHeaderState = indexHeaderState;
        this.unusable = false;
    }

    /**
     * Opens an existing database catalog from Page 0, or initializes a new catalog on an
     * empty database ({@code diskManager.getPageCount() == 0}).
     */
    public static Catalog open(BufferPoolManager bpm, DiskManager diskManager) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(diskManager, "diskManager must not be null");

        PageOwnershipRegistry registry = new PageOwnershipRegistry();
        if (diskManager.getPageCount() == 0) {
            return initializeNewCatalog(bpm, diskManager, registry);
        }
        return loadExistingCatalog(bpm, diskManager, registry);
    }

    private static Catalog initializeNewCatalog(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry registry
    ) throws IOException {
        Page metaPage = bpm.newPage();
        int metaPageId = metaPage.getPageId();
        if (metaPageId != CATALOG_META_PAGE_ID) {
            bpm.unpinPage(metaPageId, false);
            throw new IllegalStateException("Expected catalog meta page ID 0, got " + metaPageId);
        }
        registry.claimPage(CATALOG_META_PAGE_ID);
        bpm.unpinPage(CATALOG_META_PAGE_ID, false);

        TableHeap catalogHeap = TableHeap.create(bpm, CATALOG_SCHEMA, registry);
        writeMetaPageHeader(bpm, 1, catalogHeap.getFirstPageId(), 0);
        bpm.flushAllPages();
        diskManager.flush();

        return new Catalog(
                bpm,
                diskManager,
                registry,
                catalogHeap,
                1,
                0,
                new IndexHeaderState(0, 0, 0)
        );
    }

    private static Catalog loadExistingCatalog(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry registry
    ) throws IOException {
        registry.claimPage(CATALOG_META_PAGE_ID);

        int headerNextTableId;
        int catalogHeapFirstPageId;
        int headerTableCount;
        int headerNextIndexId;
        int indexHeapFirstPageId;
        int headerIndexCount;

        Page metaPage = bpm.fetchPage(CATALOG_META_PAGE_ID);
        try {
            metaPage.lockRead();
            try {
                ByteBuffer buf = metaPage.asByteBuffer();
                int magic = buf.getInt(MAGIC_OFFSET);
                int version = buf.getInt(VERSION_OFFSET);
                headerNextTableId = buf.getInt(NEXT_TABLE_ID_OFFSET);
                catalogHeapFirstPageId = buf.getInt(CATALOG_HEAP_FIRST_PAGE_OFFSET);
                headerTableCount = buf.getInt(TABLE_COUNT_OFFSET);
                headerNextIndexId = buf.getInt(NEXT_INDEX_ID_OFFSET);
                indexHeapFirstPageId = buf.getInt(INDEX_CATALOG_HEAP_FIRST_PAGE_OFFSET);
                headerIndexCount = buf.getInt(INDEX_COUNT_OFFSET);

                if (magic != MAGIC) {
                    throw new IllegalStateException(
                            "Corrupted catalog header: invalid magic 0x" + Integer.toHexString(magic)
                    );
                }
                if (version != FORMAT_VERSION) {
                    throw new IllegalStateException(
                            "Unsupported catalog format version: " + version
                    );
                }
                if (headerNextTableId < 1 || catalogHeapFirstPageId < 1 || headerTableCount < 0) {
                    throw new IllegalStateException(
                            "Corrupted catalog header counters: nextTableId=" + headerNextTableId
                                    + ", catalogHeapFirstPageId=" + catalogHeapFirstPageId
                                    + ", tableCount=" + headerTableCount
                    );
                }
                boolean uninitializedIndexes = headerNextIndexId == 0
                        && indexHeapFirstPageId == 0
                        && headerIndexCount == 0;
                boolean validIndexes = headerNextIndexId >= 1
                        && indexHeapFirstPageId >= 1
                        && headerIndexCount >= 0;
                if (!uninitializedIndexes && !validIndexes) {
                    throw new IllegalStateException(
                            "Corrupted catalog index header counters: nextIndexId=" + headerNextIndexId
                                    + ", indexCatalogHeapFirstPageId=" + indexHeapFirstPageId
                                    + ", indexCount=" + headerIndexCount
                    );
                }
            } finally {
                metaPage.unlockRead();
            }
        } finally {
            bpm.unpinPage(CATALOG_META_PAGE_ID, false);
        }

        // TableHeap.open claims all catalogHeap pages in the shared registry.
        TableHeap catalogHeap = TableHeap.open(bpm, CATALOG_SCHEMA, catalogHeapFirstPageId, registry);
        List<TableRecord> records = catalogHeap.scanAll();

        Catalog catalog = new Catalog(
                bpm,
                diskManager,
                registry,
                catalogHeap,
                headerNextTableId,
                headerTableCount,
                new IndexHeaderState(headerNextIndexId, indexHeapFirstPageId, headerIndexCount)
        );

        for (TableRecord record : records) {
            TableMetadata meta = TableMetadata.fromCatalogTuple(record.tuple());
            if (meta.tableId() >= headerNextTableId) {
                throw new IllegalStateException(
                        "Catalog inconsistency: tableId " + meta.tableId()
                                + " >= header nextTableId " + headerNextTableId
                );
            }
            String normalizedName = normalize(meta.tableName());
            if (catalog.tablesByName.containsKey(normalizedName)) {
                throw new IllegalStateException(
                        "Corrupted catalog: duplicate table name '" + meta.tableName() + "'"
                );
            }
            if (catalog.tablesById.containsKey(meta.tableId())) {
                throw new IllegalStateException(
                        "Corrupted catalog: duplicate tableId " + meta.tableId()
                );
            }

            // TableHeap.open claims all pages in this user table's chain in the shared registry.
            TableHeap userHeap = TableHeap.open(bpm, meta.schema(), meta.firstPageId(), registry);
            TableInfo info = new TableInfo(meta, userHeap);
            catalog.tablesByName.put(normalizedName, info);
            catalog.tablesById.put(meta.tableId(), info);
            catalog.tableStatementLocks.put(meta.tableId(), new ReentrantReadWriteLock());
        }

        if (catalog.tablesById.size() != headerTableCount) {
            throw new IllegalStateException(
                    "Catalog header inconsistency: header tableCount=" + headerTableCount
                            + ", loaded records=" + catalog.tablesById.size()
            );
        }

        return catalog;
    }

    /**
     * Creates a new table, persists its metadata record and updated catalog header, and returns
     * the runtime {@link TableInfo}.
     */
    public TableInfo createTable(String name, Schema schema) throws IOException {
        catalogLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(schema, "schema must not be null");
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Table name must not be null or blank");
            }

            String normalizedName = normalize(name);
            if (tablesByName.containsKey(normalizedName)) {
                throw new IllegalArgumentException("Table already exists: " + name);
            }
            if (nextTableId == Integer.MAX_VALUE) {
                throw new IllegalStateException("Maximum table ID limit reached");
            }

            // Validate name length, schema Base64 size, and serialized tuple size before allocating pages.
            TableMetadata candidateMeta = new TableMetadata(nextTableId, name, schema, 1);
            byte[] candidateBytes = candidateMeta.toCatalogTuple(CATALOG_SCHEMA).serialize();
            if (candidateBytes.length > TableHeap.MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized catalog metadata exceeds " + TableHeap.MAX_TUPLE_BYTES + " bytes"
                );
            }

            TableHeap userHeap = TableHeap.create(bpm, schema, pageRegistry);
            TableMetadata persistedMeta = new TableMetadata(
                    nextTableId, name, schema, userHeap.getFirstPageId()
            );

            catalogHeap.insertTuple(persistedMeta.toCatalogTuple(CATALOG_SCHEMA));

            try {
                bpm.flushAllPages();
                diskManager.flush();
                writeMetaPageCounters(bpm, nextTableId + 1, tableCount + 1);
                bpm.flushPage(CATALOG_META_PAGE_ID);
                diskManager.flush();
            } catch (IOException | RuntimeException ex) {
                this.unusable = true;
                throw ex;
            }

            TableInfo info = new TableInfo(persistedMeta, userHeap);
            tablesByName.put(normalizedName, info);
            tablesById.put(persistedMeta.tableId(), info);
            tableStatementLocks.put(persistedMeta.tableId(), new ReentrantReadWriteLock());
            nextTableId++;
            tableCount++;
            return info;
        } finally {
            catalogLock.unlock();
        }
    }

    public Optional<TableInfo> getTable(String name) {
        catalogLock.lock();
        try {
            ensureUsable();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Table name must not be null or blank");
            }
            return Optional.ofNullable(tablesByName.get(normalize(name)));
        } finally {
            catalogLock.unlock();
        }
    }

    public Optional<TableInfo> getTable(int tableId) {
        catalogLock.lock();
        try {
            ensureUsable();
            return Optional.ofNullable(tablesById.get(tableId));
        } finally {
            catalogLock.unlock();
        }
    }

    public boolean hasTable(String name) {
        catalogLock.lock();
        try {
            ensureUsable();
            if (name == null || name.isBlank()) {
                return false;
            }
            return tablesByName.containsKey(normalize(name));
        } finally {
            catalogLock.unlock();
        }
    }

    public List<TableInfo> listTables() {
        catalogLock.lock();
        try {
            ensureUsable();
            return List.copyOf(tablesByName.values());
        } finally {
            catalogLock.unlock();
        }
    }

    public int getTableCount() {
        catalogLock.lock();
        try {
            ensureUsable();
            return tableCount;
        } finally {
            catalogLock.unlock();
        }
    }

    public boolean isUnusable() {
        catalogLock.lock();
        try {
            return unusable;
        } finally {
            catalogLock.unlock();
        }
    }

    /**
     * Returns the per-table statement coordination {@link ReentrantReadWriteLock} without
     * acquiring {@code catalogLock}, preserving lock-order rules for statement execution.
     */
    public ReentrantReadWriteLock getTableStatementLock(int tableId) {
        ReentrantReadWriteLock lock = tableStatementLocks.get(tableId);
        if (lock == null) {
            throw new IllegalArgumentException("No statement lock registered for tableId=" + tableId);
        }
        return lock;
    }

    public PageOwnership getPageOwnership() {
        return pageRegistry;
    }

    public BufferPoolManager getBufferPoolManager() {
        return bpm;
    }

    public DiskManager getDiskManager() {
        return diskManager;
    }

    public IndexHeaderState getIndexHeaderState() {
        catalogLock.lock();
        try {
            ensureUsable();
            return indexHeaderState;
        } finally {
            catalogLock.unlock();
        }
    }

    public void updateIndexHeaderState(
            int nextIndexId,
            int indexCatalogHeapFirstPageId,
            int indexCount
    ) throws IOException {
        catalogLock.lock();
        try {
            ensureUsable();
            Page metaPage = bpm.fetchPage(CATALOG_META_PAGE_ID);
            try {
                metaPage.lockWrite();
                try {
                    ByteBuffer buf = metaPage.asByteBuffer();
                    buf.putInt(NEXT_INDEX_ID_OFFSET, nextIndexId);
                    buf.putInt(INDEX_CATALOG_HEAP_FIRST_PAGE_OFFSET, indexCatalogHeapFirstPageId);
                    buf.putInt(INDEX_COUNT_OFFSET, indexCount);
                    metaPage.markDirty();
                } finally {
                    metaPage.unlockWrite();
                }
            } finally {
                bpm.unpinPage(CATALOG_META_PAGE_ID, false);
            }
            bpm.flushPage(CATALOG_META_PAGE_ID);
            diskManager.flush();
            this.indexHeaderState = new IndexHeaderState(nextIndexId, indexCatalogHeapFirstPageId, indexCount);
        } catch (IOException | RuntimeException ex) {
            this.unusable = true;
            throw ex;
        } finally {
            catalogLock.unlock();
        }
    }

    public void markUnusable() {
        catalogLock.lock();
        try {
            this.unusable = true;
        } finally {
            catalogLock.unlock();
        }
    }

    public <T> T withCatalogLock(CatalogAction<T> action) throws IOException {
        Objects.requireNonNull(action, "action must not be null");
        catalogLock.lock();
        try {
            ensureUsable();
            return action.run();
        } finally {
            catalogLock.unlock();
        }
    }

    private static void writeMetaPageHeader(
            BufferPoolManager bpm,
            int nextTableId,
            int catalogHeapFirstPageId,
            int tableCount
    ) throws IOException {
        Page metaPage = bpm.fetchPage(CATALOG_META_PAGE_ID);
        try {
            metaPage.lockWrite();
            try {
                ByteBuffer buf = metaPage.asByteBuffer();
                buf.putInt(MAGIC_OFFSET, MAGIC);
                buf.putInt(VERSION_OFFSET, FORMAT_VERSION);
                buf.putInt(NEXT_TABLE_ID_OFFSET, nextTableId);
                buf.putInt(CATALOG_HEAP_FIRST_PAGE_OFFSET, catalogHeapFirstPageId);
                buf.putInt(TABLE_COUNT_OFFSET, tableCount);
                metaPage.markDirty();
            } finally {
                metaPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(CATALOG_META_PAGE_ID, false);
        }
    }

    private static void writeMetaPageCounters(
            BufferPoolManager bpm,
            int nextTableId,
            int tableCount
    ) throws IOException {
        Page metaPage = bpm.fetchPage(CATALOG_META_PAGE_ID);
        try {
            metaPage.lockWrite();
            try {
                ByteBuffer buf = metaPage.asByteBuffer();
                buf.putInt(NEXT_TABLE_ID_OFFSET, nextTableId);
                buf.putInt(TABLE_COUNT_OFFSET, tableCount);
                metaPage.markDirty();
            } finally {
                metaPage.unlockWrite();
            }
        } finally {
            bpm.unpinPage(CATALOG_META_PAGE_ID, false);
        }
    }

    private void ensureUsable() {
        if (unusable) {
            throw new IllegalStateException(
                    "Catalog is in an inconsistent fail-stop state after a partial persistent mutation"
            );
        }
    }

    private static String normalize(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
