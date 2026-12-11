# MiniDB

MiniDB is an educational relational database management system built from scratch in **Java 27** using custom binary `.db` storage, fixed 4096-byte pages, and standard JDK I/O (`FileChannel` and `ByteBuffer`).

## Tech Stack
- **Language:** Java 27
- **Build Tool:** Apache Maven (`3.10.3+`)
- **Testing:** JUnit 5 (`junit-jupiter`)
- **Version Control:** Git

## Implemented So Far
### Phase 1 — Persistent Disk Storage
- Standard Maven layout and JUnit 5 test setup (`pom.xml`)
- Global storage constants (`com.minidb.common.Constants` — `PAGE_SIZE = 4096`, `INVALID_PAGE_ID = -1`)
- `com.minidb.storage.DiskManager` backed by `FileChannel` and `ByteBuffer` for sequential page allocation, positional reads/writes, OS `force(true)` flushing, and `.db` alignment verification

### Phase 2 — Buffer Pool & Slotted Pages
- `com.minidb.common.RID` immutable `(pageId, slotId)` identifier with non-negative validation
- `com.minidb.storage.Page` 4096-byte buffer frame with `ReentrantReadWriteLock`, pin count, and write-lock-checked `markDirty()`
- `com.minidb.storage.LruReplacer` for O(1) LRU eviction tracking with non-mutating `peekVictim()`
- `com.minidb.storage.BufferPoolManager` and `BufferPoolFullException`:
  - Failure-safe staging reads and dirty-victim eviction preserving exact LRU ordering on failure
  - Read-latch-protected page flushing (`flushPage`, `flushAllPages`)
  - Lifecycle checks (refuses close while pinned, flushes before closing, retryable on `IOException`, idempotent close, caller retains `DiskManager` ownership)
- `com.minidb.storage.SlottedPage` 4096-byte little-endian slotted layout with 16-byte header, 8-byte slot entries, canonical tombstones (`offset = 0`, `length = -1`), dynamic free-space tracking, temporary-buffer compaction, atomic `updateRecord`, and corruption validation

### Phase 3 — Data Types, Tuples, TableHeap & Persistent Catalog
- `com.minidb.catalog.DataType` (`INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `VARCHAR`) with permanent binary type codes (`fromCode(byte)`)
- `com.minidb.catalog.Value`, `Column`, `Schema`, and strict `Utf8Codec` with nullability, structural equality, and IEEE-754 total `DOUBLE` ordering
- `com.minidb.catalog.Tuple` binary serialization (leading null bitmap + little-endian payloads + strict deserialization validation)
- `com.minidb.catalog.TableHeap` & `TableIterator` over linked `SlottedPage`s with cycle/link checking, foreign `RID` rejection, failure-safe tail-page linking, relocated-update rollback/fail-stop, and `poolSize >= 1` support
- `com.minidb.catalog.Catalog`, `TableMetadata`, `TableInfo`, and `PageOwnershipRegistry` using reserved Page `0` and an internal catalog `TableHeap` for persistent table metadata across restarts

## Planned Roadmap
- **Phase 4:** SQL Tokenizer, Recursive-Descent Parser, Basic Planner & Volcano Execution Engine
- **Phase 5:** B+ Tree Indexing & Query Optimizer
- **Phase 6:** Transactions, Write-Ahead Logging (WAL) & Crash Recovery
- **Phase 7:** Graphical Database Interface

## Project Structure
```text
MiniDB/
├── .gitignore
├── pom.xml
├── README.md
├── docs/
│   ├── disk-manager.md
│   ├── buffer-pool.md
│   ├── slotted-page.md
│   └── catalog-and-tuples.md
└── src/
    ├── main/java/com/minidb/
    │   ├── common/
    │   │   ├── Constants.java
    │   │   └── RID.java
    │   ├── storage/
    │   │   ├── BufferPoolFullException.java
    │   │   ├── BufferPoolManager.java
    │   │   ├── DiskManager.java
    │   │   ├── LruReplacer.java
    │   │   ├── Page.java
    │   │   └── SlottedPage.java
    │   └── catalog/
    │       ├── Catalog.java
    │       ├── Column.java
    │       ├── DataType.java
    │       ├── PageOwnershipRegistry.java
    │       ├── Schema.java
    │       ├── TableHeap.java
    │       ├── TableInfo.java
    │       ├── TableIterator.java
    │       ├── TableMetadata.java
    │       ├── TableRecord.java
    │       ├── Tuple.java
    │       ├── Utf8Codec.java
    │       └── Value.java
    └── test/java/com/minidb/
        ├── storage/
        │   ├── BufferPoolManagerTest.java
        │   ├── DiskManagerTest.java
        │   ├── LruReplacerTest.java
        │   ├── SlottedPageTest.java
        │   └── StorageTestSupport.java
        └── catalog/
            ├── CatalogPersistenceTest.java
            ├── TableHeapTest.java
            ├── TupleSerializationTest.java
            └── ValueAndSchemaTest.java
```

## Build & Test
```bash
mvn clean test
```

## Documentation
- [DiskManager Technical Documentation](docs/disk-manager.md)
- [Buffer Pool Manager Technical Documentation](docs/buffer-pool.md)
- [Slotted Pages & RID Technical Documentation](docs/slotted-page.md)
- [Catalog, Tuples & TableHeap Technical Documentation](docs/catalog-and-tuples.md)
