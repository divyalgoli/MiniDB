# MiniDB

MiniDB is an educational relational database management system built from scratch in **Java 27** using custom binary `.db` storage, fixed 4096-byte pages, and standard JDK I/O (`FileChannel` and `ByteBuffer`).

## Tech Stack
- **Language:** Java 27
- **Build Tool:** Apache Maven (`3.10.3+`)
- **Testing:** JUnit 5 (`junit-jupiter`)
- **Version Control:** Git

## Implemented So Far (Phase 1)
- Standard Maven layout and JUnit 5 test setup (`pom.xml`)
- Global storage constants (`com.minidb.common.Constants` — `PAGE_SIZE = 4096`, `INVALID_PAGE_ID = -1`)
- `com.minidb.storage.DiskManager` backed by `java.nio.channels.FileChannel` and `java.nio.ByteBuffer`:
  - Sequential 4096-byte page allocation with zero-initialization
  - Positional page reads and writes (`offset = (long) pageId * 4096`)
  - Explicit OS flush (`channel.force(true)`)
  - Alignment validation on reopen and boundary checks on page IDs and buffers
- Automated JUnit 5 tests for page allocation, binary round-trips, reopen persistence, boundary errors, and unaligned file detection

## Planned Roadmap
- **Phase 2:** Buffer Pool Manager & Slotted Pages
- **Phase 3:** Data Types, Schema, TableHeap & Persistent Catalog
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
│   └── disk-manager.md
└── src/
    ├── main/java/com/minidb/
    │   ├── common/Constants.java
    │   └── storage/DiskManager.java
    └── test/java/com/minidb/
        └── storage/DiskManagerTest.java
```

## Build & Test
```bash
mvn test
```

## Documentation
- [DiskManager Technical Documentation](docs/disk-manager.md)
