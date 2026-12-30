# MiniDB

MiniDB is a relational database management system built from scratch in **Java 27** using custom binary `.db` storage, fixed 4096-byte pages, Write-Ahead Logging (`.wal`), Strict Two-Phase Locking, B+Tree indexing, and standard JDK I/O (`FileChannel` and `ByteBuffer`).

## Tech Stack
- **Language:** Java 27 (`1.1.0`)
- **Build Tool:** Apache Maven (`3.10.3+`)
- **Testing:** JUnit 5 (`junit-jupiter`)
- **Version Control:** Git

## Implemented Architecture (Phases 1–6)

### Storage Engine (`com.minidb.storage`, `com.minidb.common`)
- **Fixed-Size Page Storage (`DiskManager`):** `4096`-byte aligned page allocation, positional I/O, `force(true)`, exclusive file locking, and incomplete-tail handling.
- **Buffer Pool & Slotted Pages (`BufferPoolManager`, `Page`, `LruReplacer`, `SlottedPage`):** Strict WAL-enforced dirty-page flushing (`walController`), `Page.markDirty()` under write-latch ownership enforcement, LRU frame eviction with victim preservation on read failure, and 16-byte slotted-page headers with 8-byte slots and canonical tombstones (`offset = 0`, `length = -1`).

### Catalog, Tuples & Heap Storage (`com.minidb.catalog`)
- **Types & Records:** `DataType` with permanent binary codes (`INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `VARCHAR`), `Value`, `Column`, `Schema`, strict `Utf8Codec`, null bitmaps, and `Tuple` serialization up to `4072` bytes per slotted-page record.
- **TableHeap & Persistent Catalog:** Doubly-linked `TableHeap` and `TableIterator` with Strict 2PL `[S]`/`[X]` isolation, `PageOwnershipRegistry` global page ownership tracking, and Page `0` + `catalogHeap` metadata persistence (`Catalog`).

### B+Tree Indexing & Query Optimizer (`com.minidb.index`, `com.minidb.planner`)
- **Transactional B+Tree (`BPlusTree`, `LeafPage`, `InternalPage`):** Single-pin traversal supporting `poolSize >= 1`, static logical root swapping, byte-aware splits/merges/redistribution, `IndexKey`/`IndexEntry`/`IndexRange` bounds, per-tree `ReentrantReadWriteLock`, and savepoint-aware LSN page-ownership reconciliation.
- **Index Coordination (`IndexManager`) & Optimizer:** Phase-tracked `CREATE INDEX` with provisional visibility for the creating transaction, atomic multi-index DML hooks (`onInsert`, `onUpdate`, `onDelete`), conservative table-inconsistency fail-stop handling, and rule-based `Optimizer` converting eligible predicates into `IndexScanPlan`.

### SQL Frontend, Execution & CLI REPL (`com.minidb.sql`, `com.minidb.planner`, `com.minidb.execution`, `com.minidb.cli`)
- **Supported SQL:**
  - **DDL:** `CREATE TABLE`, `CREATE INDEX`
  - **DML & Queries:** `INSERT INTO`, `SELECT` (`*` or expressions, `WHERE`), `UPDATE`, `DELETE`
  - **Transactions & Savepoints:** `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT <name>`, `ROLLBACK TO SAVEPOINT <name>`, `RELEASE SAVEPOINT <name>`
- **Execution Engine & Database Lifecycle:** Volcano `Operator` pipeline (`SeqScanOperator`, `IndexScanOperator`, `FilterOperator`, `ProjectOperator`), checked integer arithmetic and 3-valued logic (`ExpressionEvaluator`), `Database.open()` running WAL crash recovery before opening `Catalog`/`IndexManager`, retryable & fail-stop-aware `Database.close()`, and interactive `Repl` + `Main`.

### Transactions, WAL & Crash Recovery (`com.minidb.tx`)
- **Strict Two-Phase Locking (`LockManager`):** Resource locks (`CATALOG` and `TABLE(tableId)`) with `SHARED`/`EXCLUSIVE` modes, upgrade priority, FIFO fresh queueing, and deterministic Wait-For Graph deadlock detection with automatic victim rollback.
- **Write-Ahead Logging (`LogManager`, `LogRecord`, `TxPageMutator`):** Dual 40-byte WAL header slots at offsets `0` and `4096` (`8192`-byte header region), CRC32 checksums, `PAGE_ALLOCATE` forcing before disk allocation, before/after byte-diff `PAGE_WRITE` logging, and compensation log records (`CLR`).
- **Statement Coordination & Recovery (`TxStatementCoordinator`, `PhysicalUndoHandler`, `WalAnalyzer`, `RecoveryManager`):** Automatic standalone transactions, explicit multi-statement transactions with statement-level rollback savepoints, startup `Preflight -> Analysis -> Redo -> Undo`, and commit/rollback reconciliation callbacks.

## Build & Test
```bash
mvn clean test
```

## Run CLI REPL
```bash
mvn -q compile
java -cp target/classes com.minidb.cli.Main minidb.db
```

SQL statements end with `;` and may span several lines.

| Command | Description |
|---|---|
| `.tables` | List tables, sorted by name |
| `.schema [table]` | Show columns and indexes for one table or all tables |
| `.history` | List this session's statements and commands (in memory, last 500) |
| `!n` | Run history entry `n` again |
| `.cancel` | Discard the unfinished statement; a line that is exactly `.cancel` cancels even inside a string |
| `.help [command]` | Show grouped help or help for one command |
| `.exit` / `.quit` | Exit |

A transaction still open at `.exit`, `.quit` or end of input is rolled back, never committed. Numeric columns are right-aligned and control characters are shown escaped (for example `\n`). Errors are labelled by kind, such as `Syntax Error:` or `Semantic Error:`.

## Documentation
- [DiskManager Technical Documentation](docs/disk-manager.md)
- [Buffer Pool Manager Technical Documentation](docs/buffer-pool.md)
- [Slotted Pages & RID Technical Documentation](docs/slotted-page.md)
- [Catalog, Tuples & TableHeap Technical Documentation](docs/catalog-and-tuples.md)
- [SQL Frontend, Planner & Execution Documentation](docs/sql-execution.md)
- [B+Tree Indexing & Query Optimizer Documentation](docs/btree-and-optimizer.md)
- [Transactions, WAL & Crash Recovery Documentation](docs/transactions-and-recovery.md)
