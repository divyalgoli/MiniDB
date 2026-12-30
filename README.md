# MiniDB

MiniDB is a relational database management system built from scratch in **Java 27** using custom binary `.db` storage, fixed 4096-byte pages, Write-Ahead Logging (`.wal`), Strict Two-Phase Locking, B+Tree indexing, and standard JDK I/O (`FileChannel` and `ByteBuffer`), accompanied by **MiniDB Studio** (JavaFX 27 desktop workbench) and an interactive CLI REPL.

## Tech Stack
- **Language:** Java 27 (`1.2.0`)
- **GUI Framework:** JavaFX `27.0.1.1` (`org.openjfx:javafx-controls`, `javafx-maven-plugin:0.0.8`)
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

## Requirements
- **JDK:** Java 27 (`java -version` 27+)
- **Maven:** Apache Maven `3.10.3+` (automatically resolves `org.openjfx:javafx-controls:27.0.1.1` and `org.openjfx:javafx-maven-plugin:0.0.8` from Maven Central)
- **Desktop Display:** Graphical desktop session required for JavaFX (`MiniDB Studio`); headless builds/tests also support the CLI and engine suites.

## Build & Test
```bash
mvn clean test
```

## Run MiniDB Studio (Desktop GUI)
```bash
mvn javafx:run
```
`javafx-maven-plugin` launches `com.minidb.gui.StudioLauncher` with `--enable-native-access=javafx.graphics`.

### MiniDB Studio Features (`com.minidb.gui`)
- **Single-Threaded Engine Session (`DatabaseSession`):** Runs all database operations (open, switch, SQL execution, scripts, metadata inspection, rollback, close) on one dedicated worker thread to preserve Strict 2PL and thread-bound transaction affinity without blocking the JavaFX Application Thread.
- **Database Explorer & Schema Inspector:** Browse tables, columns (`INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `VARCHAR(n)`), nullability, and B+Tree indexes; auto-refreshes after DDL changes.
- **SQL Worksheet:** Execute selected SQL (`Run` / `Ctrl+Enter`) as a single statement or run the full editor as a multi-statement script (`Run Script` / `Ctrl+Shift+Enter`).
- **Results Grid & Execution Messages:** Tabbed `TableView` grids preserving SQL `NULL`, empty-row schemas, and right-aligned numeric columns; DML affected-row counts; CLI-matched error categorization (`Syntax`, `Semantic`, `Execution`, `Transaction`, `Resource`, `Storage`, `Request`, `State`); and preservation of earlier script results on later statement failures.
- **Query History (`QueryHistoryStore`):** Bounded in-memory log (up to 500 commands); selecting an entry loads its SQL into the Worksheet without executing it, and `Clear History` asks for confirmation.
- **Safe Transaction Lifecycle:** Displays connection, `.db` path, and active/fail-stop transaction badges in the status bar; never implicitly commits active transactions when switching, closing, or exiting.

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

## Current Supported SQL & Limitations
- **Supported SQL:** `CREATE TABLE`, `CREATE INDEX`, `INSERT INTO`, `SELECT ... FROM ... [WHERE ...]`, `UPDATE ... SET ... [WHERE ...]`, `DELETE FROM ... [WHERE ...]`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`.
- **SQL Limitations:** Single-table queries only (no `JOIN`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, subqueries, or aggregates); no `ALTER TABLE`, `DROP TABLE`, `DROP INDEX`, `PRIMARY KEY`, or `FOREIGN KEY` constraints.
- **Studio Limitations:** Embedded exclusive `.db` lock allows one database file open per session; `QueryHistoryStore` is in-memory only (cleared when Studio exits); opening selects existing `.db` files on disk (create new `.db` files via CLI or tests if needed).

## Documentation
- [DiskManager Technical Documentation](docs/disk-manager.md)
- [Buffer Pool Manager Technical Documentation](docs/buffer-pool.md)
- [Slotted Pages & RID Technical Documentation](docs/slotted-page.md)
- [Catalog, Tuples & TableHeap Technical Documentation](docs/catalog-and-tuples.md)
- [SQL Frontend, Planner & Execution Documentation](docs/sql-execution.md)
- [B+Tree Indexing & Query Optimizer Documentation](docs/btree-and-optimizer.md)
- [Transactions, WAL & Crash Recovery Documentation](docs/transactions-and-recovery.md)
