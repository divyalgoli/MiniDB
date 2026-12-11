# MiniDB

MiniDB is an educational relational database management system built from scratch in **Java 27** using custom binary `.db` storage, fixed 4096-byte pages, and standard JDK I/O (`FileChannel` and `ByteBuffer`).

## Tech Stack
- **Language:** Java 27
- **Build Tool:** Apache Maven (`3.10.3+`)
- **Testing:** JUnit 5 (`junit-jupiter`)
- **Version Control:** Git

## Implemented So Far
### Phase 1 — Persistent Disk Storage
- `com.minidb.common.Constants` (`PAGE_SIZE = 4096`, `INVALID_PAGE_ID = -1`)
- `com.minidb.storage.DiskManager` (`FileChannel` + `ByteBuffer` page allocation, positional I/O, `force(true)`, alignment checks)

### Phase 2 — Buffer Pool & Slotted Pages
- `com.minidb.common.RID`, `Page`, `LruReplacer`, `BufferPoolManager`, `BufferPoolFullException`, `SlottedPage` (16-byte header, 8-byte slots, canonical tombstones, compaction, corruption validation)

### Phase 3 — Data Types, Tuples, TableHeap & Persistent Catalog
- `com.minidb.catalog`: `DataType` (permanent binary codes), `Value`, `Column`, `Schema`, `Utf8Codec`, `Tuple`, `TableHeap`, `TableIterator`, `Catalog`, `PageOwnershipRegistry`

### Phase 4 — SQL Frontend, Planner, Execution Engine & CLI REPL
- `com.minidb.sql`: `Tokenizer`, `Token`, `TokenType`, `SqlType`, sealed `Statement` & `Expression` ASTs, recursive-descent `Parser`
- `com.minidb.planner`: `Planner`, `BoundExpression`, `LogicalPlan`, `PhysicalPlan` (type/nullability checks, widening casts, projection schema inference)
- `com.minidb.execution`: Volcano row `Operator`s (`SeqScanOperator`, `FilterOperator`, `ProjectOperator`), `StatementExecutor`s (`Insert`, `Update`, `Delete`, `CreateTable`), `ExpressionEvaluator` (SQL 3VL & checked arithmetic), `ExecutionEngine`, `Database`
- `com.minidb.cli`: interactive `Repl` and `Main` entry point

## Planned Roadmap
- **Phase 5:** B+ Tree Indexing & Query Optimizer
- **Phase 6:** Transactions, Write-Ahead Logging (WAL) & Crash Recovery
- **Phase 7:** Graphical Database Interface

## Build & Test
```bash
mvn clean test
```

## Run CLI REPL
```bash
mvn -q compile
java -cp target/classes com.minidb.cli.Main minidb.db
```

## Documentation
- [DiskManager Technical Documentation](docs/disk-manager.md)
- [Buffer Pool Manager Technical Documentation](docs/buffer-pool.md)
- [Slotted Pages & RID Technical Documentation](docs/slotted-page.md)
- [Catalog, Tuples & TableHeap Technical Documentation](docs/catalog-and-tuples.md)
- [SQL Frontend, Planner & Execution Documentation](docs/sql-execution.md)
