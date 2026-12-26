package com.minidb.catalog;

import com.minidb.common.PageOwnership;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.tx.AllocationResult;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxPageMutator;
import com.minidb.tx.TxRuntime;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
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
    private final TxRuntime txRuntime;
    private final DirectTxPolicy txPolicy;
    private final Map<String, TableInfo> tablesByName = new LinkedHashMap<>();
    private final Map<Integer, TableInfo> tablesById = new HashMap<>();
    private final ConcurrentHashMap<Integer, ReentrantReadWriteLock> tableStatementLocks = new ConcurrentHashMap<>();
    private final ReentrantLock catalogLock = new ReentrantLock();

    private int nextTableId;
    private int tableCount;
    private IndexHeaderState indexHeaderState;
    private TableHeap pendingCreatedTableHeap;
    private volatile boolean unusable;

    private Catalog(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry pageRegistry,
            TableHeap catalogHeap,
            TxRuntime txRuntime,
            DirectTxPolicy txPolicy,
            int nextTableId,
            int tableCount,
            IndexHeaderState indexHeaderState
    ) {
        this.bpm = bpm;
        this.diskManager = diskManager;
        this.pageRegistry = pageRegistry;
        this.catalogHeap = catalogHeap;
        this.txRuntime = txRuntime;
        this.txPolicy = txPolicy;
        this.nextTableId = nextTableId;
        this.tableCount = tableCount;
        this.indexHeaderState = indexHeaderState;
        this.unusable = false;
    }

    /**
     * Opens an existing database catalog from Page 0, or initializes a new catalog on an
     * empty database ({@code diskManager.getPageCount() == 0}) in legacy non-WAL mode.
     */
    public static Catalog open(BufferPoolManager bpm, DiskManager diskManager) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(diskManager, "diskManager must not be null");

        PageOwnershipRegistry registry = new PageOwnershipRegistry();
        if (diskManager.getPageCount() == 0) {
            return initializeNewCatalog(bpm, diskManager, registry);
        }
        return loadExistingCatalog(bpm, diskManager, registry, null, DirectTxPolicy.NONE);
    }

    /**
     * Opens an existing WAL-backed database catalog or initializes Page 0 and the system catalog
     * heap inside an atomic WAL transaction.
     */
    public static Catalog open(
            BufferPoolManager bpm,
            DiskManager diskManager,
            TxRuntime txRuntime
    ) throws IOException {
        Objects.requireNonNull(bpm, "bpm must not be null");
        Objects.requireNonNull(diskManager, "diskManager must not be null");
        Objects.requireNonNull(txRuntime, "txRuntime must not be null");
        if (!bpm.isWalEnforced() || bpm.getWalController() != txRuntime.manager().getLogManager()) {
            throw new IllegalStateException("Catalog TxRuntime and BufferPoolManager must share one WAL");
        }

        PageOwnershipRegistry registry = new PageOwnershipRegistry();
        Catalog catalog;
        if (diskManager.getPageCount() == 0) {
            catalog = initializeNewCatalogTx(bpm, diskManager, registry, txRuntime);
        } else {
            catalog = loadExistingCatalog(bpm, diskManager, registry, txRuntime, DirectTxPolicy.AUTO_COMMIT);
        }
        txRuntime.manager().addRollbackReconciler(catalog::reconcileAfterRollback);
        return catalog;
    }

    private static Catalog initializeNewCatalogTx(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry registry,
            TxRuntime txRuntime
    ) throws IOException {
        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        boolean metaClaimed = false;
        TableHeap catalogHeap = null;
        try {
            if (txManager.getLockManager().getHeldMode(tx.getId(), LockResource.CATALOG).orElse(null)
                    != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, LockResource.CATALOG);
            }
            AllocationResult<Void> metaAlloc = txRuntime.mutator().allocate(tx, LockResource.CATALOG, scratch -> null);
            if (metaAlloc.pageId() != CATALOG_META_PAGE_ID) {
                throw new IllegalStateException("Expected catalog meta page ID 0, got " + metaAlloc.pageId());
            }
            registry.claimPage(CATALOG_META_PAGE_ID);
            metaClaimed = true;

            catalogHeap = TableHeap.create(
                    bpm, CATALOG_SCHEMA, registry, txRuntime, LockResource.CATALOG, DirectTxPolicy.AUTO_COMMIT, false
            );
            int catalogFirstPageId = catalogHeap.getFirstPageId();
            txRuntime.mutator().mutate(tx, LockResource.CATALOG, CATALOG_META_PAGE_ID, scratch -> {
                ByteBuffer buf = scratch.asByteBuffer();
                buf.putInt(MAGIC_OFFSET, MAGIC);
                buf.putInt(VERSION_OFFSET, FORMAT_VERSION);
                buf.putInt(NEXT_TABLE_ID_OFFSET, 1);
                buf.putInt(CATALOG_HEAP_FIRST_PAGE_OFFSET, catalogFirstPageId);
                buf.putInt(TABLE_COUNT_OFFSET, 0);
                return null;
            });

            if (ownedTx) {
                txManager.commit(tx);
            }
            return new Catalog(
                    bpm,
                    diskManager,
                    registry,
                    catalogHeap,
                    txRuntime,
                    DirectTxPolicy.AUTO_COMMIT,
                    1,
                    0,
                    new IndexHeaderState(0, 0, 0)
            );
        } catch (IOException | RuntimeException | Error ex) {
            if (catalogHeap != null) {
                catalogHeap.releaseAllOwnedPages();
            }
            if (metaClaimed) {
                registry.releasePage(CATALOG_META_PAGE_ID);
            }
            rollbackCatalogTxOnFailure(txManager, tx, ownedTx, savepoint, ex);
            throw ex;
        }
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
                null,
                DirectTxPolicy.NONE,
                1,
                0,
                new IndexHeaderState(0, 0, 0)
        );
    }

    private static Catalog loadExistingCatalog(
            BufferPoolManager bpm,
            DiskManager diskManager,
            PageOwnershipRegistry registry,
            TxRuntime txRuntime,
            DirectTxPolicy txPolicy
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
        TableHeap catalogHeap = txRuntime == null
                ? TableHeap.open(bpm, CATALOG_SCHEMA, catalogHeapFirstPageId, registry)
                : TableHeap.open(bpm, CATALOG_SCHEMA, catalogHeapFirstPageId, registry,
                        txRuntime, LockResource.CATALOG, txPolicy, false);
        List<TableRecord> records = catalogHeap.scanAllDirect();

        Catalog catalog = new Catalog(
                bpm,
                diskManager,
                registry,
                catalogHeap,
                txRuntime,
                txPolicy,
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
            TableHeap userHeap = txRuntime == null
                    ? TableHeap.open(bpm, meta.schema(), meta.firstPageId(), registry)
                    : TableHeap.open(bpm, meta.schema(), meta.firstPageId(), registry,
                            txRuntime, LockResource.table(meta.tableId()), txPolicy, false);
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
        if (txRuntime == null) {
            return createTableLegacy(name, schema);
        }
        return createTableTx(name, schema);
    }

    private TableInfo createTableLegacy(String name, Schema schema) throws IOException {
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

    private TableInfo createTableTx(String name, Schema schema) throws IOException {
        catalogLock.lock();
        try {
            ensureUsable();
            Objects.requireNonNull(schema, "schema must not be null");
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Table name must not be null or blank");
            }
            if (tablesByName.containsKey(normalize(name))) {
                throw new IllegalArgumentException("Table already exists: " + name);
            }
            if (nextTableId == Integer.MAX_VALUE) {
                throw new IllegalStateException("Maximum table ID limit reached");
            }
            TableMetadata candidateMeta = new TableMetadata(nextTableId, name, schema, 1);
            byte[] candidateBytes = candidateMeta.toCatalogTuple(CATALOG_SCHEMA).serialize();
            if (candidateBytes.length > TableHeap.MAX_TUPLE_BYTES) {
                throw new IllegalArgumentException(
                        "Serialized catalog metadata exceeds " + TableHeap.MAX_TUPLE_BYTES + " bytes"
                );
            }
        } finally {
            catalogLock.unlock();
        }

        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        try {
            if (txManager.getLockManager().getHeldMode(tx.getId(), LockResource.CATALOG).orElse(null)
                    != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, LockResource.CATALOG);
            }

            TableInfo info;
            String normalizedName;
            int assignedTableId;
            boolean lockHeld = true;
            catalogLock.lock();
            try {
                ensureUsable();
                normalizedName = normalize(name);
                if (tablesByName.containsKey(normalizedName)) {
                    throw new IllegalArgumentException("Table already exists: " + name);
                }
                if (nextTableId == Integer.MAX_VALUE) {
                    throw new IllegalStateException("Maximum table ID limit reached");
                }
                assignedTableId = nextTableId;
                int updatedNextTableId = assignedTableId + 1;
                int updatedTableCount = tableCount + 1;

                LockResource tableResource = LockResource.table(assignedTableId);
                if (txManager.getLockManager().getHeldMode(tx.getId(), tableResource).orElse(null)
                        != LockMode.EXCLUSIVE) {
                    txManager.acquireExclusiveLock(tx, tableResource);
                }

                TableHeap userHeap = TableHeap.create(
                        bpm, schema, pageRegistry, txRuntime, tableResource, txPolicy, false
                );
                this.pendingCreatedTableHeap = userHeap;
                try {
                    TableMetadata persistedMeta = new TableMetadata(
                            assignedTableId, name, schema, userHeap.getFirstPageId()
                    );
                    catalogHeap.insertTuple(persistedMeta.toCatalogTuple(CATALOG_SCHEMA));
                    txRuntime.mutator().mutate(tx, LockResource.CATALOG, CATALOG_META_PAGE_ID, scratch -> {
                        ByteBuffer buf = scratch.asByteBuffer();
                        buf.putInt(NEXT_TABLE_ID_OFFSET, updatedNextTableId);
                        buf.putInt(TABLE_COUNT_OFFSET, updatedTableCount);
                        return null;
                    });
                    info = new TableInfo(persistedMeta, userHeap);
                } finally {
                    if (ownedTx) {
                        // Defer publication until commit succeeds so other sessions never see uncommitted DDL.
                        catalogLock.unlock();
                        lockHeld = false;
                    }
                }

                if (!ownedTx) {
                    tablesByName.put(normalizedName, info);
                    tablesById.put(assignedTableId, info);
                    tableStatementLocks.put(assignedTableId, new ReentrantReadWriteLock());
                    nextTableId = updatedNextTableId;
                    tableCount = updatedTableCount;
                    this.pendingCreatedTableHeap = null;
                }
            } finally {
                if (lockHeld) {
                    catalogLock.unlock();
                }
            }

            if (ownedTx) {
                txManager.commit(tx);
                catalogLock.lock();
                try {
                    tablesByName.put(normalizedName, info);
                    tablesById.put(assignedTableId, info);
                    tableStatementLocks.put(assignedTableId, new ReentrantReadWriteLock());
                    nextTableId = assignedTableId + 1;
                    tableCount++;
                    pendingCreatedTableHeap = null;
                } finally {
                    catalogLock.unlock();
                }
            }
            return info;
        } catch (IOException | RuntimeException | Error ex) {
            rollbackCatalogTxOnFailure(txManager, tx, ownedTx, savepoint, ex);
            catalogLock.lock();
            try {
                if (pendingCreatedTableHeap != null) {
                    pendingCreatedTableHeap.releaseAllOwnedPages();
                    pendingCreatedTableHeap = null;
                }
                if (txManager.isFailStop()) {
                    this.unusable = true;
                }
            } finally {
                catalogLock.unlock();
            }
            throw ex;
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
        return unusable || (txRuntime != null && txRuntime.manager().isFailStop());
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

    public TxRuntime getTxRuntime() {
        return txRuntime;
    }

    public DirectTxPolicy getTxPolicy() {
        return txPolicy;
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

    /**
     * Updates the index catalog header counters stored on Page 0.
     *
     * <p><strong>Lock order contract:</strong> in WAL-enabled mode ({@code txRuntime != null}),
     * callers must acquire {@link LockResource#CATALOG} in {@code EXCLUSIVE} mode before acquiring
     * {@code catalogLock} (i.e., do not invoke this from inside {@link #withCatalogLock} without
     * already holding {@code LockResource.CATALOG} {@code EXCLUSIVE}).
     */
    public void updateIndexHeaderState(
            int nextIndexId,
            int indexCatalogHeapFirstPageId,
            int indexCount
    ) throws IOException {
        if (txRuntime == null) {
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
            return;
        }

        catalogLock.lock();
        try {
            ensureUsable();
        } finally {
            catalogLock.unlock();
        }

        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long savepoint = tx.getLastLSN();
        try {
            if (txManager.getLockManager().getHeldMode(tx.getId(), LockResource.CATALOG).orElse(null)
                    != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, LockResource.CATALOG);
            }
            boolean lockHeld = true;
            catalogLock.lock();
            try {
                ensureUsable();
                txRuntime.mutator().mutate(tx, LockResource.CATALOG, CATALOG_META_PAGE_ID, scratch -> {
                    ByteBuffer buf = scratch.asByteBuffer();
                    buf.putInt(NEXT_INDEX_ID_OFFSET, nextIndexId);
                    buf.putInt(INDEX_CATALOG_HEAP_FIRST_PAGE_OFFSET, indexCatalogHeapFirstPageId);
                    buf.putInt(INDEX_COUNT_OFFSET, indexCount);
                    return null;
                });
                if (ownedTx) {
                    catalogLock.unlock();
                    lockHeld = false;
                } else {
                    this.indexHeaderState = new IndexHeaderState(nextIndexId, indexCatalogHeapFirstPageId, indexCount);
                }
            } finally {
                if (lockHeld) {
                    catalogLock.unlock();
                }
            }
            if (ownedTx) {
                txManager.commit(tx);
                catalogLock.lock();
                try {
                    this.indexHeaderState = new IndexHeaderState(nextIndexId, indexCatalogHeapFirstPageId, indexCount);
                } finally {
                    catalogLock.unlock();
                }
            }
        } catch (IOException | RuntimeException | Error ex) {
            rollbackCatalogTxOnFailure(txManager, tx, ownedTx, savepoint, ex);
            if (txManager.isFailStop()) {
                markUnusable();
            }
            throw ex;
        }
    }

    /**
     * Reconciles in-memory catalog counters, table registries, and affected {@link TableHeap}
     * page chains with restored Page 0 / catalog-heap bytes after WAL rollback.
     */
    public void reconcileAfterRollback(Transaction tx, boolean fullRollback) throws IOException {
        Objects.requireNonNull(tx, "tx must not be null");
        catalogLock.lock();
        try {
            if (unusable) {
                return;
            }
            if (pendingCreatedTableHeap != null) {
                pendingCreatedTableHeap.releaseAllOwnedPages();
                pendingCreatedTableHeap = null;
            }

            boolean heldCatalogX = txRuntime.manager().getLockManager()
                    .getHeldMode(tx.getId(), LockResource.CATALOG).orElse(null) == LockMode.EXCLUSIVE;

            if (heldCatalogX) {
                catalogHeap.reconcileChainFromRoot();
                Page metaPage = bpm.fetchPage(CATALOG_META_PAGE_ID);
                int restoredNextTableId;
                int restoredTableCount;
                IndexHeaderState restoredIndexHeader;
                try {
                    metaPage.lockRead();
                    try {
                        ByteBuffer buf = metaPage.asByteBuffer();
                        restoredNextTableId = buf.getInt(NEXT_TABLE_ID_OFFSET);
                        restoredTableCount = buf.getInt(TABLE_COUNT_OFFSET);
                        restoredIndexHeader = new IndexHeaderState(
                                buf.getInt(NEXT_INDEX_ID_OFFSET),
                                buf.getInt(INDEX_CATALOG_HEAP_FIRST_PAGE_OFFSET),
                                buf.getInt(INDEX_COUNT_OFFSET)
                        );
                    } finally {
                        metaPage.unlockRead();
                    }
                } finally {
                    bpm.unpinPage(CATALOG_META_PAGE_ID, false);
                }

                List<Integer> droppedIds = new ArrayList<>();
                for (TableInfo info : tablesById.values()) {
                    if (info.tableId() >= restoredNextTableId) {
                        droppedIds.add(info.tableId());
                    }
                }
                for (int droppedId : droppedIds) {
                    TableInfo dropped = tablesById.remove(droppedId);
                    if (dropped != null) {
                        tablesByName.remove(normalize(dropped.name()));
                        tableStatementLocks.remove(droppedId);
                        dropped.tableHeap().releaseAllOwnedPages();
                    }
                }
                if (tablesById.size() != restoredTableCount) {
                    this.unusable = true;
                    throw new IllegalStateException(
                            "Catalog rollback reconciliation count mismatch: expected " + restoredTableCount
                                    + ", found " + tablesById.size()
                    );
                }
                this.nextTableId = restoredNextTableId;
                this.tableCount = restoredTableCount;
                this.indexHeaderState = restoredIndexHeader;
            }

            for (TableInfo info : tablesById.values()) {
                if (txRuntime.manager().getLockManager()
                        .getHeldMode(tx.getId(), LockResource.table(info.tableId())).orElse(null)
                        == LockMode.EXCLUSIVE) {
                    info.tableHeap().reconcileChainFromRoot();
                }
            }
        } catch (IOException | RuntimeException | Error ex) {
            this.unusable = true;
            throw ex;
        } finally {
            catalogLock.unlock();
        }
    }

    private static void rollbackCatalogTxOnFailure(
            TransactionManager txManager,
            Transaction tx,
            boolean ownedTx,
            long savepoint,
            Throwable primary
    ) {
        if (ownedTx) {
            if (tx.getState() == TransactionState.ACTIVE && !txManager.isFailStop()) {
                try {
                    txManager.rollback(tx);
                } catch (Throwable rollbackEx) {
                    primary.addSuppressed(rollbackEx);
                }
            }
        } else if (tx.getState() == TransactionState.ACTIVE
                && !txManager.isFailStop()
                && !txManager.isDeferredStatementRollback()
                && tx.getLastLSN() > savepoint) {
            try {
                txManager.rollbackTo(tx, savepoint);
            } catch (Throwable rollbackEx) {
                primary.addSuppressed(rollbackEx);
            }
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
        if (unusable || (txRuntime != null && txRuntime.manager().isFailStop())) {
            throw new IllegalStateException(
                    "Catalog is in an inconsistent fail-stop state after a partial persistent mutation"
            );
        }
    }

    private static String normalize(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
