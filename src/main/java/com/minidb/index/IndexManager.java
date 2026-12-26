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
import com.minidb.common.Constants;
import com.minidb.common.PageOwnership;
import com.minidb.common.RID;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.tx.CommitReconciler;
import com.minidb.tx.DirectTxPolicy;
import com.minidb.tx.LockManager;
import com.minidb.tx.LockMode;
import com.minidb.tx.LockResource;
import com.minidb.tx.RollbackReconciler;
import com.minidb.tx.Transaction;
import com.minidb.tx.TransactionManager;
import com.minidb.tx.TransactionState;
import com.minidb.tx.TxRuntime;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Coordinates B+Tree index creation, persistence, reopen verification, DML maintenance,
 * and fail-stop consistency checks over {@link Catalog}.
 *
 * <p><strong>Lock hierarchy:</strong> {@code LockManager (CATALOG -> TABLE) -> Catalog.catalogLock ->
 * IndexManager.indexLock -> Table statementLock -> BPlusTree.treeLock -> TableHeap.tableLock ->
 * TransactionManager.checkpointBarrier -> BufferPoolManager.poolLock -> Page.latch -> DiskManager}.
 */
public final class IndexManager implements AutoCloseable {

    @FunctionalInterface
    public interface MaintenanceHook {
        void beforeIndexMutation(int tableId, String operation) throws IOException;
    }

    private enum CreatePhase {
        INIT,
        LAZY_HEAP_CREATED,
        TREE_ALLOCATED,
        BACKFILLED,
        METADATA_INSERTED,
        HEADER_UPDATED,
        HOOK_CHECKED,
        PUBLISHED
    }

    private record ProvisionalEntry(
            IndexInfo info,
            long completeLSN
    ) {
    }

    private static final class InFlightCreateIndex {
        private final int tableId;
        private final long preCreateSavepoint;
        private volatile CreatePhase phase = CreatePhase.INIT;
        private volatile boolean lazyHeapCreatedByOp;
        private volatile BPlusTree tree;

        private InFlightCreateIndex(int tableId, long preCreateSavepoint) {
            this.tableId = tableId;
            this.preCreateSavepoint = preCreateSavepoint;
        }
    }

    private static final class ProvisionalIndexState {
        private final long txnId;
        private final int baseNextIndexId;
        private final int baseIndexCount;
        private volatile TableHeap effectiveIndexCatalogHeap;
        private volatile boolean lazyHeapCreated;
        private volatile long lazyHeapCreateLSN = Constants.INVALID_LSN;
        private final Map<String, IndexInfo> byName = new ConcurrentHashMap<>();
        private final Map<Integer, CopyOnWriteArrayList<IndexInfo>> byTableId = new ConcurrentHashMap<>();
        private final List<ProvisionalEntry> entries = new CopyOnWriteArrayList<>();
        private volatile InFlightCreateIndex inFlight;

        private ProvisionalIndexState(
                long txnId,
                int baseNextIndexId,
                int baseIndexCount,
                TableHeap baseIndexCatalogHeap
        ) {
            this.txnId = txnId;
            this.baseNextIndexId = baseNextIndexId;
            this.baseIndexCount = baseIndexCount;
            this.effectiveIndexCatalogHeap = baseIndexCatalogHeap;
        }

        private int effectiveNextIndexId() {
            return baseNextIndexId + entries.size();
        }

        private int effectiveIndexCount() {
            return baseIndexCount + entries.size();
        }
    }

    private final Catalog catalog;
    private final BufferPoolManager bpm;
    private final DiskManager diskManager;
    private final PageOwnership pageOwnership;
    private final TxRuntime txRuntime;
    private final ReentrantLock indexLock = new ReentrantLock();
    private final CommitReconciler commitReconciler;
    private final RollbackReconciler rollbackReconciler;

    private final Map<String, IndexInfo> indexesByName = new ConcurrentHashMap<>();
    private final Map<Integer, CopyOnWriteArrayList<IndexInfo>> indexesByTableId = new ConcurrentHashMap<>();
    private final Set<Integer> inconsistentTables = ConcurrentHashMap.newKeySet();

    private TableHeap indexCatalogHeap;
    private int nextIndexId;
    private int indexCount;
    private volatile ProvisionalIndexState provisionalState;
    private volatile boolean unusable;
    private volatile boolean closed;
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
        this.txRuntime = catalog.getTxRuntime();
        this.indexCatalogHeap = indexCatalogHeap;
        this.nextIndexId = nextIndexId;
        this.indexCount = indexCount;
        this.unusable = false;
        this.closed = false;
        this.commitReconciler = this.txRuntime == null ? null : this::reconcileAfterCommit;
        this.rollbackReconciler = this.txRuntime == null ? null : new RollbackReconciler() {
            @Override
            public void reconcileAfterRollback(Transaction tx, boolean fullRollback) throws IOException {
                IndexManager.this.reconcileAfterRollback(tx, fullRollback, tx.getBeginLSN());
            }

            @Override
            public void reconcileAfterRollback(Transaction tx, boolean fullRollback, long targetLSN) throws IOException {
                IndexManager.this.reconcileAfterRollback(tx, fullRollback, targetLSN);
            }
        };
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
        TxRuntime txRuntime = catalog.getTxRuntime();
        if (header.indexCatalogHeapFirstPageId() == 0) {
            IndexManager manager = new IndexManager(catalog, null, 1, 0);
            manager.registerReconcilers();
            return manager;
        }

        BufferPoolManager bpm = catalog.getBufferPoolManager();
        PageOwnership ownership = catalog.getPageOwnership();
        TableHeap indexCatHeap = TableHeap.open(
                bpm,
                IndexMetadata.INDEX_CATALOG_SCHEMA,
                header.indexCatalogHeapFirstPageId(),
                ownership,
                txRuntime,
                txRuntime == null ? null : LockResource.CATALOG,
                txRuntime == null ? DirectTxPolicy.NONE : DirectTxPolicy.AUTO_COMMIT,
                false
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
                    newRootId -> manager.persistRootUpdate(infoHolder[0], newRootId),
                    txRuntime,
                    txRuntime == null ? null : LockResource.table(meta.tableId()),
                    txRuntime == null ? DirectTxPolicy.NONE : DirectTxPolicy.AUTO_COMMIT,
                    false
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

        manager.registerReconcilers();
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
        ensureUsable();

        if (txRuntime == null) {
            return catalog.withCatalogLock(() -> createIndexLocked(indexName, tableName, columnIndex));
        }
        return createIndexTransactional(indexName, tableName, columnIndex);
    }

    private IndexInfo createIndexTransactional(String indexName, String tableName, int columnIndex)
            throws IOException {
        TransactionManager txManager = txRuntime.manager();
        Transaction existing = txManager.currentTransaction().orElse(null);
        boolean ownedTx = existing == null;
        Transaction tx = ownedTx ? txManager.begin(false) : txManager.requireActiveTransaction();
        long preCreateSavepoint = tx.getLastLSN();
        try {
            LockManager lockManager = txManager.getLockManager();
            if (lockManager.getHeldMode(tx.getId(), LockResource.CATALOG).orElse(null) != LockMode.EXCLUSIVE) {
                for (LockResource heldRes : lockManager.getHeldResources(tx.getId())) {
                    if (heldRes instanceof LockResource.TableResource) {
                        throw new IllegalStateException(
                                "Cannot acquire CATALOG lock after TABLE lock (" + heldRes
                                        + "); create indexes before table DML or in a separate transaction"
                        );
                    }
                }
                txManager.acquireExclusiveLock(tx, LockResource.CATALOG);
            }

            TableInfo resolvedTable = catalog.getTable(tableName)
                    .orElseThrow(() -> new IllegalArgumentException("Unknown table: " + tableName));
            LockResource tableRes = LockResource.table(resolvedTable.tableId());
            if (lockManager.getHeldMode(tx.getId(), tableRes).orElse(null) != LockMode.EXCLUSIVE) {
                txManager.acquireExclusiveLock(tx, tableRes);
            }

            String normalizedIdx = normalize(indexName);
            InFlightCreateIndex[] inFlightHolder = new InFlightCreateIndex[1];
            TableInfo[] tableHolder = new TableInfo[1];
            Column[] colHolder = new Column[1];
            int[] assignedIdHolder = new int[1];
            int[] countAfterHolder = new int[1];
            boolean[] needLazyHeapHolder = new boolean[1];

            // Phase 2a: preflight validation + reserve inFlight under catalogLock -> indexLock.
            catalog.withCatalogLock(() -> {
                indexLock.lock();
                try {
                    ensureUsable();
                    TableInfo table = catalog.getTable(tableName)
                            .orElseThrow(() -> new IllegalArgumentException("Unknown table: " + tableName));
                    tableHolder[0] = table;
                    ensureTableConsistent(table.tableId());

                    ProvisionalIndexState activeProv = activeProvisionalFor(tx.getId().value());
                    if (indexesByName.containsKey(normalizedIdx)
                            || (activeProv != null && activeProv.byName.containsKey(normalizedIdx))) {
                        throw new IllegalArgumentException("Index already exists: " + indexName);
                    }
                    Column col = validateIndexedColumn(table, columnIndex, tableName);
                    colHolder[0] = col;

                    checkDuplicateColumnIndex(indexesByTableId.get(table.tableId()), columnIndex, table.name(), col.name());
                    if (activeProv != null) {
                        checkDuplicateColumnIndex(
                                activeProv.byTableId.get(table.tableId()), columnIndex, table.name(), col.name()
                        );
                    }

                    ProvisionalIndexState p = activeProv;
                    if (p == null) {
                        p = new ProvisionalIndexState(tx.getId().value(), nextIndexId, indexCount, indexCatalogHeap);
                        this.provisionalState = p;
                    }
                    if (p.inFlight != null) {
                        throw new IllegalStateException("Another CREATE INDEX operation is already in flight");
                    }

                    int assignedIndexId = p.effectiveNextIndexId();
                    if (assignedIndexId == Integer.MAX_VALUE) {
                        throw new IllegalStateException("Maximum index ID limit reached");
                    }
                    int countBefore = p.effectiveIndexCount();
                    new IndexMetadata(assignedIndexId, indexName, table.tableId(), columnIndex, col.type(), 1)
                            .toCatalogTuple();

                    assignedIdHolder[0] = assignedIndexId;
                    countAfterHolder[0] = countBefore + 1;

                    InFlightCreateIndex inFlight = new InFlightCreateIndex(table.tableId(), preCreateSavepoint);
                    p.inFlight = inFlight;
                    inFlightHolder[0] = inFlight;
                    needLazyHeapHolder[0] = (p.effectiveIndexCatalogHeap == null);
                    return null;
                } finally {
                    indexLock.unlock();
                }
            });

            InFlightCreateIndex inFlight = inFlightHolder[0];
            // Phase 2b: optional lazy indexCatalogHeap creation with zero in-memory locks held.
            if (needLazyHeapHolder[0]) {
                TableHeap createdCatHeap = TableHeap.create(
                        bpm,
                        IndexMetadata.INDEX_CATALOG_SCHEMA,
                        pageOwnership,
                        txRuntime,
                        LockResource.CATALOG,
                        DirectTxPolicy.AUTO_COMMIT,
                        false
                );
                long heapLsn = tx.getLastLSN();
                indexLock.lock();
                try {
                    ProvisionalIndexState p = activeProvisionalFor(tx.getId().value());
                    if (p == null || p.inFlight != inFlight) {
                        throw new IllegalStateException("Lost in-flight CREATE INDEX state during lazy heap creation");
                    }
                    inFlight.lazyHeapCreatedByOp = true;
                    p.effectiveIndexCatalogHeap = createdCatHeap;
                    p.lazyHeapCreated = true;
                    p.lazyHeapCreateLSN = heapLsn;
                    inFlight.phase = CreatePhase.LAZY_HEAP_CREATED;
                } finally {
                    indexLock.unlock();
                }
                catalog.updateIndexHeaderState(
                        assignedIdHolder[0],
                        createdCatHeap.getFirstPageId(),
                        countAfterHolder[0] - 1
                );
            }

            // Phase 3: create BPlusTree outside tableStatementLock, then backfill under tableStatementLock ONLY.
            TableInfo table = tableHolder[0];
            Column col = colHolder[0];
            IndexInfo[] infoHolder = new IndexInfo[1];
            BPlusTree tree = BPlusTree.create(
                    bpm,
                    col.type(),
                    pageOwnership,
                    newRootId -> {
                        if (infoHolder[0] != null) {
                            persistRootUpdate(infoHolder[0], newRootId);
                        }
                    },
                    txRuntime,
                    tableRes,
                    DirectTxPolicy.AUTO_COMMIT,
                    false
            );
            inFlight.tree = tree;
            inFlight.phase = CreatePhase.TREE_ALLOCATED;

            ReentrantReadWriteLock tableLock = catalog.getTableStatementLock(table.tableId());
            tableLock.writeLock().lock();
            txManager.beginDeferredStatementRollback();
            try {
                try {
                    TableIterator it = table.tableHeap().iterator();
                    while (it.hasNext()) {
                        TableRecord rec = it.next();
                        Optional<IndexKey> keyOpt = extractIndexKey(rec.tuple(), columnIndex);
                        if (keyOpt.isPresent()) {
                            tree.insert(keyOpt.get(), rec.rid());
                        }
                    }
                } catch (UncheckedIOException uio) {
                    throw uio.getCause();
                }
                inFlight.phase = CreatePhase.BACKFILLED;
            } finally {
                txManager.endDeferredStatementRollback();
                tableLock.writeLock().unlock();
            }

            // Phase 4a: insert metadata + update Page 0 + hook with zero indexLock/catalogLock contention.
            TableHeap targetIndexHeap;
            indexLock.lock();
            try {
                ensureUsable();
                ProvisionalIndexState p = activeProvisionalFor(tx.getId().value());
                if (p == null || p.inFlight != inFlight || p.effectiveIndexCatalogHeap == null) {
                    throw new IllegalStateException("Lost in-flight CREATE INDEX state before metadata insert");
                }
                targetIndexHeap = p.effectiveIndexCatalogHeap;
            } finally {
                indexLock.unlock();
            }

            IndexMetadata meta = new IndexMetadata(
                    assignedIdHolder[0],
                    indexName,
                    table.tableId(),
                    columnIndex,
                    col.type(),
                    tree.getRootPageId()
            );
            RID metaRid = targetIndexHeap.insertTuple(meta.toCatalogTuple());
            inFlight.phase = CreatePhase.METADATA_INSERTED;

            catalog.updateIndexHeaderState(
                    assignedIdHolder[0] + 1,
                    targetIndexHeap.getFirstPageId(),
                    countAfterHolder[0]
            );
            inFlight.phase = CreatePhase.HEADER_UPDATED;

            maintenanceHook.beforeIndexMutation(table.tableId(), "CREATE_INDEX_PUBLISH");
            inFlight.phase = CreatePhase.HOOK_CHECKED;

            // Phase 4b: provisional publish under indexLock.
            IndexInfo info;
            indexLock.lock();
            try {
                ensureUsable();
                ProvisionalIndexState p = activeProvisionalFor(tx.getId().value());
                if (p == null || p.inFlight != inFlight) {
                    throw new IllegalStateException("Lost in-flight CREATE INDEX state before publication");
                }
                IndexInfo created = new IndexInfo(meta, metaRid, tree);
                infoHolder[0] = created;
                p.byName.put(normalizedIdx, created);
                p.byTableId.computeIfAbsent(table.tableId(), k -> new CopyOnWriteArrayList<>()).add(created);
                p.entries.add(new ProvisionalEntry(created, tx.getLastLSN()));
                p.inFlight = null;
                inFlight.phase = CreatePhase.PUBLISHED;
                info = created;
            } finally {
                indexLock.unlock();
            }

            if (ownedTx) {
                txManager.commit(tx);
            }
            return info;
        } catch (IOException | RuntimeException | Error ex) {
            cleanupCreateIndexFailure(txManager, tx, ownedTx, preCreateSavepoint, ex);
            throw ex;
        }
    }

    private void cleanupCreateIndexFailure(
            TransactionManager txManager,
            Transaction tx,
            boolean ownedTx,
            long preCreateSavepoint,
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
        } else if (tx.getState() == TransactionState.ACTIVE && !txManager.isFailStop()) {
            if (tx.getLastLSN() > preCreateSavepoint) {
                try {
                    txManager.rollbackTo(tx, preCreateSavepoint);
                } catch (Throwable rollbackEx) {
                    primary.addSuppressed(rollbackEx);
                }
            } else {
                // Failed during preflight before logging any WAL record; clear any empty INIT provisional wrapper.
                indexLock.lock();
                try {
                    ProvisionalIndexState p = activeProvisionalFor(tx.getId().value());
                    if (p != null) {
                        p.inFlight = null;
                        if (p.entries.isEmpty() && !p.lazyHeapCreated) {
                            this.provisionalState = null;
                        }
                    }
                } finally {
                    indexLock.unlock();
                }
            }
        }
        if (txManager.isFailStop()) {
            this.unusable = true;
            catalog.markUnusable();
        }
    }

    private static void checkDuplicateColumnIndex(
            List<IndexInfo> existingList,
            int columnIndex,
            String tableName,
            String colName
    ) {
        if (existingList == null) {
            return;
        }
        for (IndexInfo existing : existingList) {
            if (existing.columnIndex() == columnIndex) {
                throw new IllegalArgumentException(
                        "An index already exists on " + tableName + "(" + colName + ")"
                );
            }
        }
    }

    private ProvisionalIndexState activeProvisionalFor(long txnId) {
        ProvisionalIndexState p = this.provisionalState;
        return (p != null && p.txnId == txnId) ? p : null;
    }

    private static Column validateIndexedColumn(TableInfo table, int columnIndex, String tableName) {
        if (columnIndex < 0 || columnIndex >= table.schema().getColumnCount()) {
            throw new IllegalArgumentException(
                    "Invalid columnIndex " + columnIndex + " for table " + tableName
            );
        }
        Column col = table.schema().getColumn(columnIndex);
        if (col.type() == DataType.VARCHAR && col.maxLength() > IndexKey.MAX_INDEX_KEY_BYTES) {
            throw new IllegalArgumentException(
                    "Cannot index VARCHAR(" + col.maxLength() + "): exceeds MAX_INDEX_KEY_BYTES ("
                            + IndexKey.MAX_INDEX_KEY_BYTES + ")"
            );
        }
        return col;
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
        Column col = validateIndexedColumn(table, columnIndex, tableName);
        checkDuplicateColumnIndex(indexesByTableId.get(table.tableId()), columnIndex, table.name(), col.name());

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
        ensureUsable();
        String key = normalize(indexName);
        IndexInfo committed = indexesByName.get(key);
        if (committed != null) {
            return Optional.of(committed);
        }
        ProvisionalIndexState prov = visibleProvisionalState();
        return prov == null ? Optional.empty() : Optional.ofNullable(prov.byName.get(key));
    }

    /**
     * Returns usable indexes for {@code tableId}, failing fast if the table's indexes are
     * in an inconsistent fail-stop state.
     */
    public List<IndexInfo> getUsableIndexesForTable(int tableId) {
        ensureTableConsistent(tableId);
        List<IndexInfo> committed = indexesByTableId.get(tableId);
        ProvisionalIndexState prov = visibleProvisionalState();
        List<IndexInfo> provisional = prov == null ? null : prov.byTableId.get(tableId);
        if ((committed == null || committed.isEmpty()) && (provisional == null || provisional.isEmpty())) {
            return List.of();
        }
        List<IndexInfo> result = new ArrayList<>();
        appendUsableIndexes(committed, result);
        appendUsableIndexes(provisional, result);
        return List.copyOf(result);
    }

    private static void appendUsableIndexes(List<IndexInfo> source, List<IndexInfo> out) {
        if (source == null || source.isEmpty()) {
            return;
        }
        for (IndexInfo info : source) {
            if (!info.isUsable()) {
                throw new IllegalStateException(
                        "Index '" + info.name() + "' is in an inconsistent fail-stop state"
                );
            }
            out.add(info);
        }
    }

    private ProvisionalIndexState visibleProvisionalState() {
        if (txRuntime == null) {
            return null;
        }
        ProvisionalIndexState p = this.provisionalState;
        if (p == null) {
            return null;
        }
        Transaction current = txRuntime.manager().currentTransaction().orElse(null);
        return (current != null && current.getId().value() == p.txnId) ? p : null;
    }

    public void ensureTableConsistent(int tableId) {
        ensureUsable();
        if (inconsistentTables.contains(tableId)) {
            throw new IllegalStateException(
                    "Table (id=" + tableId + ") has inconsistent indexes after a partial maintenance failure"
            );
        }
    }

    /**
     * Maintains all indexes for a newly inserted tuple. Caller must hold the table write lock
     * (and in WAL mode, an active transaction holding {@code TABLE(tableId) [X]}).
     */
    public void onInsert(int tableId, RID rid, Tuple tuple) throws IOException {
        requireWalDmlPreconditions(tableId);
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
     * Caller must hold the table write lock (and in WAL mode, an active transaction holding {@code TABLE(tableId) [X]}).
     */
    public void onUpdate(int tableId, RID oldRid, Tuple oldTuple, RID newRid, Tuple newTuple) throws IOException {
        requireWalDmlPreconditions(tableId);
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
     * Maintains all indexes for a deleted tuple. Caller must hold the table write lock
     * (and in WAL mode, an active transaction holding {@code TABLE(tableId) [X]}).
     */
    public void onDelete(int tableId, RID rid, Tuple oldTuple) throws IOException {
        requireWalDmlPreconditions(tableId);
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

    private void requireWalDmlPreconditions(int tableId) {
        ensureTableConsistent(tableId);
        if (txRuntime == null) {
            return;
        }
        Transaction tx = txRuntime.manager().requireActiveTransaction();
        LockMode held = txRuntime.manager().getLockManager()
                .getHeldMode(tx.getId(), LockResource.table(tableId))
                .orElse(null);
        if (held != LockMode.EXCLUSIVE) {
            throw new IllegalStateException(
                    "Transaction " + tx.getId() + " must hold EXCLUSIVE lock on TABLE(" + tableId
                            + ") for index maintenance"
            );
        }
    }

    public boolean isUnusable() {
        return unusable || catalog.isUnusable() || (txRuntime != null && txRuntime.manager().isFailStop());
    }

    public boolean isClosed() {
        return closed;
    }

    public boolean isTableInconsistent(int tableId) {
        return inconsistentTables.contains(tableId);
    }

    @Override
    public void close() {
        indexLock.lock();
        try {
            if (closed) {
                return;
            }
            boolean failStop = txRuntime != null && txRuntime.manager().isFailStop();
            if (failStop) {
                this.unusable = true;
                if (txRuntime != null) {
                    txRuntime.manager().removeCommitReconciler(commitReconciler);
                    txRuntime.manager().removeRollbackReconciler(rollbackReconciler);
                }
                ProvisionalIndexState p = this.provisionalState;
                if (p != null) {
                    if (p.inFlight != null && p.inFlight.tree != null) {
                        p.inFlight.tree.closeOnFailStop();
                    }
                    for (ProvisionalEntry entry : p.entries) {
                        entry.info().tree().closeOnFailStop();
                    }
                    this.provisionalState = null;
                }
                for (IndexInfo info : indexesByName.values()) {
                    info.tree().closeOnFailStop();
                }
                closed = true;
                return;
            }
            if (provisionalState != null) {
                throw new IllegalStateException(
                        "Cannot close IndexManager while transaction " + provisionalState.txnId
                                + " has active provisional index state"
                );
            }
            for (IndexInfo info : indexesByName.values()) {
                long activeTxn = info.tree().getActiveTxnId();
                if (activeTxn != -1L) {
                    throw new IllegalStateException(
                            "Cannot close IndexManager while transaction " + activeTxn
                                    + " has uncommitted changes on index '" + info.name() + "'"
                    );
                }
            }
            if (txRuntime != null) {
                txRuntime.manager().removeCommitReconciler(commitReconciler);
                txRuntime.manager().removeRollbackReconciler(rollbackReconciler);
            }
            for (IndexInfo info : indexesByName.values()) {
                info.tree().close();
            }
            closed = true;
        } finally {
            indexLock.unlock();
        }
    }

    private void registerReconcilers() {
        if (txRuntime != null) {
            txRuntime.manager().addCommitReconciler(commitReconciler);
            txRuntime.manager().addRollbackReconciler(rollbackReconciler);
        }
    }

    private void reconcileAfterCommit(Transaction tx) {
        Objects.requireNonNull(tx, "tx must not be null");
        indexLock.lock();
        try {
            if (closed || unusable) {
                this.unusable = true;
                throw new IllegalStateException("Cannot commit-reconcile closed or unusable IndexManager");
            }
            long txId = tx.getId().value();
            ProvisionalIndexState p = this.provisionalState;
            if (p != null && p.txnId == txId) {
                if (p.inFlight != null) {
                    throw new IllegalStateException(
                            "Cannot commit while CREATE INDEX is still in flight at phase " + p.inFlight.phase
                    );
                }
                for (ProvisionalEntry entry : p.entries) {
                    IndexInfo info = entry.info();
                    info.tree().reconcileAfterCommit(tx);
                    indexesByName.put(normalize(info.name()), info);
                    indexesByTableId
                            .computeIfAbsent(info.tableId(), k -> new CopyOnWriteArrayList<>())
                            .add(info);
                }
                this.indexCatalogHeap = p.effectiveIndexCatalogHeap;
                this.nextIndexId = p.effectiveNextIndexId();
                this.indexCount = p.effectiveIndexCount();
                this.provisionalState = null;
            }
            for (IndexInfo info : indexesByName.values()) {
                info.tree().reconcileAfterCommit(tx);
            }
        } catch (RuntimeException | Error ex) {
            this.unusable = true;
            catalog.markUnusable();
            throw ex;
        } finally {
            indexLock.unlock();
        }
    }

    private void reconcileAfterRollback(Transaction tx, boolean fullRollback, long targetLSN) throws IOException {
        Objects.requireNonNull(tx, "tx must not be null");
        indexLock.lock();
        try {
            if (closed || unusable) {
                this.unusable = true;
                throw new IllegalStateException("Cannot rollback-reconcile closed or unusable IndexManager");
            }
            long txId = tx.getId().value();
            long effectiveTarget = fullRollback ? tx.getBeginLSN() : targetLSN;
            Catalog.IndexHeaderState restoredHeader = catalog.getIndexHeaderState();

            ProvisionalIndexState p = this.provisionalState;
            if (p != null && p.txnId == txId) {
                InFlightCreateIndex inFlight = p.inFlight;
                if (inFlight != null) {
                    if (inFlight.tree != null) {
                        inFlight.tree.reconcileAfterRollback(tx, fullRollback, effectiveTarget);
                    }
                    if (fullRollback || effectiveTarget <= inFlight.preCreateSavepoint) {
                        p.inFlight = null;
                    }
                }

                for (int i = p.entries.size() - 1; i >= 0; i--) {
                    ProvisionalEntry entry = p.entries.get(i);
                    IndexInfo info = entry.info();
                    info.tree().reconcileAfterRollback(tx, fullRollback, effectiveTarget);
                    if (fullRollback || entry.completeLSN() > effectiveTarget) {
                        p.entries.remove(i);
                        p.byName.remove(normalize(info.name()));
                        CopyOnWriteArrayList<IndexInfo> tableList = p.byTableId.get(info.tableId());
                        if (tableList != null) {
                            tableList.remove(info);
                        }
                    }
                }

                if (restoredHeader.indexCatalogHeapFirstPageId() == 0) {
                    if (p.lazyHeapCreated
                            && p.effectiveIndexCatalogHeap != null
                            && (fullRollback || p.lazyHeapCreateLSN > effectiveTarget)) {
                        p.effectiveIndexCatalogHeap.releaseRolledBackCreatePages();
                        p.effectiveIndexCatalogHeap = null;
                        p.lazyHeapCreated = false;
                        p.lazyHeapCreateLSN = Constants.INVALID_LSN;
                    }
                } else if (p.effectiveIndexCatalogHeap != null
                        && holdsCatalogExclusive(tx)) {
                    p.effectiveIndexCatalogHeap.reconcileChainFromRoot();
                }

                if (restoredHeader.indexCatalogHeapFirstPageId() == 0) {
                    if (restoredHeader.nextIndexId() != 0 || restoredHeader.indexCount() != 0) {
                        throw new IllegalStateException(
                                "IndexManager rollback header mismatch: expected (0,0) when catalog heap missing, got ("
                                        + restoredHeader.nextIndexId() + "," + restoredHeader.indexCount() + ")"
                        );
                    }
                    boolean heapCreationRolledBack = fullRollback || p.lazyHeapCreateLSN > effectiveTarget;
                    if (!p.entries.isEmpty() || (p.lazyHeapCreated && (heapCreationRolledBack || p.inFlight == null))) {
                        throw new IllegalStateException(
                                "IndexManager rollback header mismatch: provisional index state remained after full heap rollback"
                        );
                    }
                } else {
                    if (p.effectiveNextIndexId() != restoredHeader.nextIndexId()
                            || p.effectiveIndexCount() != restoredHeader.indexCount()) {
                        throw new IllegalStateException(
                                "IndexManager rollback header mismatch: restored=("
                                        + restoredHeader.nextIndexId() + "," + restoredHeader.indexCount()
                                        + "), effective=(" + p.effectiveNextIndexId() + "," + p.effectiveIndexCount() + ")"
                        );
                    }
                }
                if (fullRollback || (p.entries.isEmpty() && !p.lazyHeapCreated && p.inFlight == null)) {
                    this.provisionalState = null;
                }
            } else {
                if (restoredHeader.indexCatalogHeapFirstPageId() == 0) {
                    if (indexCatalogHeap != null || nextIndexId != 1 || indexCount != 0
                            || restoredHeader.nextIndexId() != 0 || restoredHeader.indexCount() != 0) {
                        throw new IllegalStateException(
                                "IndexManager rollback header mismatch: restored=("
                                        + restoredHeader.nextIndexId() + "," + restoredHeader.indexCount()
                                        + "), committed=(" + nextIndexId + "," + indexCount + ")"
                        );
                    }
                } else {
                    if (indexCatalogHeap != null && holdsCatalogExclusive(tx)) {
                        indexCatalogHeap.reconcileChainFromRoot();
                    }
                    if (nextIndexId != restoredHeader.nextIndexId()
                            || indexCount != restoredHeader.indexCount()) {
                        throw new IllegalStateException(
                                "IndexManager rollback header mismatch: restored=("
                                        + restoredHeader.nextIndexId() + "," + restoredHeader.indexCount()
                                        + "), committed=(" + nextIndexId + "," + indexCount + ")"
                        );
                    }
                }
            }

            for (IndexInfo info : indexesByName.values()) {
                info.tree().reconcileAfterRollback(tx, fullRollback, effectiveTarget);
            }
            inconsistentTables.removeIf(tid -> catalog.getTable(tid).isEmpty());
        } catch (IOException | RuntimeException | Error ex) {
            this.unusable = true;
            catalog.markUnusable();
            throw ex;
        } finally {
            indexLock.unlock();
        }
    }

    private boolean holdsCatalogExclusive(Transaction tx) {
        return txRuntime.manager().getLockManager()
                .getHeldMode(tx.getId(), LockResource.CATALOG)
                .orElse(null) == LockMode.EXCLUSIVE;
    }

    public void setMaintenanceHook(MaintenanceHook hook) {
        this.maintenanceHook = Objects.requireNonNull(hook, "hook must not be null");
    }

    private void markTableIndexesUnusable(int tableId) {
        inconsistentTables.add(tableId);
        markIndexListUnusable(indexesByTableId.get(tableId));
        ProvisionalIndexState p = this.provisionalState;
        if (p != null) {
            markIndexListUnusable(p.byTableId.get(tableId));
        }
    }

    private void markIndexListUnusable(List<IndexInfo> indexes) {
        if (indexes == null) {
            return;
        }
        for (IndexInfo info : indexes) {
            if (txRuntime == null) {
                info.markUnusable();
            } else {
                // Keep BPlusTree operational for WAL rollback/savepoint reconciliation; IndexManager blocks use via inconsistentTables.
                info.markInconsistentOnly();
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
        if (closed) {
            throw new IllegalStateException("IndexManager is closed");
        }
        if (isUnusable()) {
            throw new IllegalStateException("IndexManager is in an unusable fail-stop state");
        }
    }

    private static String normalize(String name) {
        return name.toLowerCase(Locale.ROOT);
    }
}
