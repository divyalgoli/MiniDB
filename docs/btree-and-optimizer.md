# B+Tree Indexing & Query Optimizer (Phase 5)

MiniDB implements persistent B+Tree indexes in `com.minidb.index` backed by fixed `4096`-byte buffer-pool pages (`Magic = 0x42545245`), integrated with a rule-based physical `Optimizer` (`com.minidb.planner`) and per-table statement coordination locks in `ExecutionEngine`.

## 1. Key Model & Composite Uniqueness

- **`IndexKey`**: Supports non-null `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, and `VARCHAR` values up to `MAX_INDEX_KEY_BYTES = 1024` UTF-8 bytes.
  - `DOUBLE`: rejects `NaN` and canonicalizes `-0.0` to `+0.0` for exact equality parity with SQL expressions.
  - `VARCHAR`: ordered via `String.compareTo` so B+Tree range scans match Phase 4 `ExpressionEvaluator` character-by-character, including supplementary Unicode code points.
  - `NULL` and `NaN` values are omitted from B+Tree entries (SQL `=` / `<` / `<=` / `>` / `>=` against `NULL` evaluate to `UNKNOWN`).
- **`IndexEntry`**: Composite `(IndexKey, RID)` ordered first by `IndexKey` then by `(RID.pageId, RID.slotId)`, supporting duplicate index keys natively without overflow lists.
- **`IndexRange`**: Explicit key-only range bounds `(lowKey, lowInclusive, highKey, highInclusive)` with no synthetic sentinel `RID`s.

## 2. 4096-Byte Slotted Node Layouts (`LITTLE_ENDIAN`)

Both `InternalPage` and `LeafPage` inherit shared validation and slot helpers from `BPlusTreePage`:

- **Common header prefix (bytes `0..23`)**:
  - `0..3`: Magic `0x42545245` (`"BTRE"`)
  - `4`: Page type (`1 = PAGE_TYPE_INTERNAL`, `2 = PAGE_TYPE_LEAF`)
  - `5`: Permanent `DataType` code
  - `6..7`: Reserved (`0`)
  - `8..11`: `entryCount`
  - `12..15`: `parentPageId` (`INVALID_PAGE_ID = -1` for root)
  - `16..19`: `leftmostChildPageId` (internal) / `nextPageId` (leaf)
  - `20..23`: `freeSpacePointer` (end of compactable upward-growing payload region)
- **`LeafPage` (`HEADER_SIZE = 28`, `PAYLOAD_BUDGET = 4068` bytes)**:
  - `24..27`: `prevPageId`
  - Sorted `8`-byte slot directory `(recordOffset, recordLength)` growing forward from byte `28`; `(keyBytes + 8-byte RID)` records packed backward from byte `4096`.
- **`InternalPage` (`HEADER_SIZE = 24`, `PAYLOAD_BUDGET = 4072` bytes)**:
  - Sorted `8`-byte slot directory from byte `24`; `(separator keyBytes + 8-byte RID + 4-byte rightChildPageId)` records packed backward from byte `4096`.
- **Byte capacity check**:
  - Maximum leaf record = `8` (slot) + `4` (`VARCHAR` len prefix) + `1024` (key) + `8` (`RID`) = `1044` bytes; 3 worst-case records fit inside `4068` bytes (`3132 <= 4068`).
  - Maximum internal record = `8` (slot) + `4` + `1024` + `8` (`RID`) + `4` (`rightChildPageId`) = `1048` bytes; 3 worst-case records fit inside `4072` bytes (`3144 <= 4072`).
  - Minimum structural occupancy invariant: every non-root `LeafPage` holds `>= 1` entry, and every non-root `InternalPage` holds `>= 1` separator (`>= 2` children). `PREFERRED_MIN_BYTES` (`PAYLOAD_BUDGET / 2`) guides byte-balanced splits and opportunistic borrowing while allowing non-empty underfull nodes whose merge would exceed `PAYLOAD_BUDGET` to remain valid.

## 3. B+Tree Operations & Single-Pin Buffer Discipline

`BPlusTree` protects each tree with a `ReentrantReadWriteLock` and integrates with `TxRuntime` and `LockResource.table(tableId)`:
- `search` and `rangeScan` acquire Strict 2PL `[S]` (reusing an active transaction or auto-committing when unbound) before acquiring the tree `readLock`.
- `insert` and `delete` acquire Strict 2PL `[X]` before acquiring the tree `writeLock`.
- When WAL-backed, trees use static logical root swapping (root-content swap rather than updating `rootPageId` in catalog tuples) and maintain an LSN-tagged ownership journal (`ALLOCATE` / `RETIRE`) reconciled after durable commit or rollback (`RollbackReconciler` / `CommitReconciler`, delegated through `IndexManager` with `registerReconciler = false` for managed indexes).
- Every traversal unpins parent/sibling pages before pinning child/neighbor pages, holding **at most 1 pinned page at a time**, allowing arbitrarily tall B+Trees to operate with a `BufferPoolManager` capacity of `1` frame.
- Splits divide entries by cumulative packed byte size rather than raw entry count, update `parentPageId` across all moved children, and propagate upward recursively (growing a new root when root overflows).
- Deletions compact nodes before checking `PREFERRED_MIN_BYTES`, borrow from left or right siblings while preserving at least one entry in the donor, merge when combined packed bytes fit inside `PAYLOAD_BUDGET`, contract root when an internal root reaches zero separators, and invoke `propagateSubtreeMinimumChange()` whenever the minimum key in any subtree changes.

## 4. Index Persistence, Ownership & Fail-Stop Consistency

- **Page 0 Header Compatibility**: Databases created in Phases 1–4 store zeros in Page 0 bytes `20..31` and open cleanly with zero indexes. On the first `CREATE INDEX`, `IndexManager` lazily allocates `indexCatalogHeap` (`TableHeap` using `IndexMetadata.INDEX_CATALOG_SCHEMA`) and records `indexVersion=1`, `indexCatalogFirstPageId`, and `indexCount` in Page 0.
- **Physical Page Ownership**: `com.minidb.common.PageOwnership` exposes `claimPage`, `releasePage`, and `ownsPage` to `BPlusTree` and `TableHeap` while keeping `Catalog`'s `PageOwnershipRegistry` package-private. During `IndexManager.open()`, every reachable B+Tree page is validated for structural integrity and ownership, and every active key/RID pair is cross-checked against `TableHeap` records. Aborted WAL creations verify zeroed disk page headers before releasing page claims.
- **Fail-Stop & Transactional Consistency Policy**:
  - `CREATE INDEX` in WAL mode tracks `InFlightCreateIndex` phases and stages uncommitted indexes in thread-scoped `ProvisionalIndexState` (visible only to the creating transaction) until durable commit, enforcing `CATALOG` before `TABLE` lock ordering.
  - Recoverable failures during `CREATE INDEX` roll back cleanly to the pre-create savepoint without poisoning `IndexManager` or `Catalog`.
  - In WAL mode, `onInsert`, `onUpdate`, and `onDelete` require an active transaction holding `LockResource.table(tableId) [X]` and share a single transaction boundary with `TableHeap` via `TxStatementCoordinator`. A maintenance failure marks the affected table inconsistent until clean database reopen (`verifyTableIndexesConsistent`), while `TxStatementCoordinator` rolls back the failed statement cleanly inside recoverable explicit transactions.
  - `IndexManager.close()` refuses closure while provisional or uncommitted tree transactions remain active (unless fail-stopped) and unregisters its commit/rollback reconcilers.

## 5. SQL Support, Optimizer & Concurrency Control

- **SQL & Planner**: `Tokenizer` and `Parser` support `CREATE INDEX <index_name> ON <table> (<column>)` while preserving complete independence of `com.minidb.sql` from catalog and storage classes.
- **Rule-Based Optimizer**: `Optimizer` converts `LogicalFilter(LogicalSeqScan)` subtrees into `IndexScanPlan` when conjuncts compare an indexed column against a non-null, losslessly compatible literal (`=`, `<`, `<=`, `>`, `>=`, including reversed operands and intersected `AND` ranges). Exact equality predicates take priority over two-sided ranges, which take priority over one-sided ranges; unsupported predicates (`OR`, `NOT`, `IS NULL`, `!=`, arithmetic expressions, `NaN`, or incompatible cross-type literals) retain `SeqScanPlan`. Remaining conjuncts stay in a residual `FilterPlan`.
- **Per-Table & Global Coordination**: Statements coordinate under the global lock hierarchy:
  `LockManager (CATALOG -> TABLE) -> Catalog.catalogLock -> IndexManager.indexLock -> Table statementLock -> BPlusTree.treeLock -> TableHeap.tableLock -> TransactionManager.checkpointBarrier -> BufferPoolManager.poolLock -> Page.latch -> DiskManager`.
