# MiniDB

**A relational database management system built from scratch in Java 27, with a command-line interface and MiniDB Studio desktop workbench.**

<p align="left">
  <a href="https://github.com/divyalgoli/MiniDB/releases/tag/v1.2.1"><img src="https://img.shields.io/badge/release-v1.2.1-2E8B57" alt="MiniDB v1.2.1"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT License"></a>
  <img src="https://img.shields.io/badge/Java-27-orange?logo=openjdk" alt="Java 27">
  <img src="https://img.shields.io/badge/JavaFX-27.0.1.1-2F6DB3" alt="JavaFX 27.0.1.1">
  <img src="https://img.shields.io/badge/build-Maven-C71A36?logo=apachemaven" alt="Maven">
</p>

MiniDB is an educational, embedded relational database project. It includes a custom page-based storage engine, a SQL execution pipeline, persistent B+Tree indexes, transactions, Write-Ahead Logging (WAL), crash recovery, a CLI REPL, and **MiniDB Studio**, a JavaFX desktop interface for browsing databases and running SQL.

> **Latest release:** [MiniDB Studio 1.2.1](https://github.com/divyalgoli/MiniDB/releases/tag/v1.2.1)
> **Quick start:** [MiniDB Studio 1.2.1 User Guide](docs/MiniDB_Studio_1.2.1_Quick_Start_Guide.pdf)

---

## MiniDB Studio

MiniDB Studio provides a graphical workbench for opening local `.db` files, inspecting their structure, writing SQL, and viewing query results.

### Database Explorer and Schema Inspector

Browse tables, columns, data types, nullability, and indexes from the desktop interface.

![MiniDB Studio database explorer and schema inspector](docs/screenshots/database-explorer.jpg)

### SQL Worksheet and Results Grid

Write and execute SQL statements, view result sets in a grid, and inspect execution status and timings.

![MiniDB Studio SQL worksheet and results grid](docs/screenshots/sql-results.jpg)

### Transaction status

Studio shows the active transaction state and requires an explicit choice when closing or switching databases with an active transaction. It does not implicitly commit an open transaction.

![MiniDB Studio active transaction status](docs/screenshots/transaction-status.jpg)

### Studio features

- **Create & Open Databases:** Create a new `.db` file via **File → New Database...** (`Ctrl+N`) without overwriting existing database, WAL, or lock files, or open an existing `.db` via **File → Open Database...** (`Ctrl+O`).
- **Database Explorer:** Browse tables, columns, and indexes.
- **Schema Inspector:** Inspect column names, data types, nullability, and index metadata.
- **SQL Worksheet:** Run selected SQL with `Ctrl+Enter`, or run the full editor as a script with `Ctrl+Shift+Enter`.
- **Results Grid:** View query results in tabs, including empty result sets and SQL `NULL` values.
- **Execution Messages:** Review query outcomes, affected-row counts, errors, and execution timings.
- **Query History:** Review recent submitted SQL and load a previous command into the worksheet without executing it.
- **Transaction safety:** View transaction status and choose whether to roll back or cancel when closing or switching a database with an active transaction.

Query history is kept in memory for the current Studio session (up to 500 entries) and is cleared when Studio exits.

---

## Download and install (v1.2.1)

MiniDB Studio **1.2.1** ships self-contained desktop installers and portable archives with a bundled Java 27 + JavaFX 27.0.1.1 runtime (no separate Java installation needed when using the packaged builds), including both **MiniDB Studio** and **`minidb-cli`**:

| Platform | Architecture | Native Installer | Portable App Image |
|---|---|---|---|
| Windows | x64 | `minidb-studio-1.2.1-windows-x64.msi` | `minidb-studio-1.2.1-windows-x64-app-image.zip` |
| Linux | x64 | `minidb-studio-1.2.1-linux-x64.deb` | `minidb-studio-1.2.1-linux-x64-app-image.tar.gz` |
| macOS | Apple Silicon (ARM64) | `minidb-studio-1.2.1-macos-arm64-unsigned.dmg` | `minidb-studio-1.2.1-osx-aarch64-app-image.tar.gz` |
| macOS | Intel (x64) | `minidb-studio-1.2.1-macos-x64-unsigned.dmg` | `minidb-studio-1.2.1-osx-x64-app-image.tar.gz` |

- **Verify downloads:** Check files against `SHA256SUMS.txt` on the [v1.2.1 release page](https://github.com/divyalgoli/MiniDB/releases/tag/v1.2.1) (`sha256sum -c SHA256SUMS.txt`).
- **Windows (`.msi`):** Double-click `minidb-studio-1.2.1-windows-x64.msi` (supports custom install directory, Start Menu/Desktop shortcuts, in-place upgrades, and preserves user `.db` files outside the install folder).
- **Linux (`.deb`):** Install with `sudo apt install ./minidb-studio-1.2.1-linux-x64.deb` (installs under `/opt/minidb-studio`, registers desktop shortcut and `minidb-cli`, preserves external user `.db` files on removal).
- **macOS (`.dmg`):** Open the matching Intel/ARM64 `.dmg`, accept the MIT license prompt, and drag `MiniDB Studio.app` to Applications.
- **Unsigned installer notice:** Windows `.msi` and macOS `-unsigned.dmg` packages are currently **unsigned** (and macOS builds are not Apple-notarized). Windows SmartScreen or macOS Gatekeeper may require explicit user approval before opening.

---

## Build from source

### Requirements

| Requirement | Version |
|---|---|
| JDK | Java 27 (the project is configured for Java release 27) |
| Apache Maven | 3.10.3 or newer |
| JavaFX | 27.0.1.1 (resolved by Maven when running from source) |
| Desktop environment | Required to run MiniDB Studio |

An internet connection is required the first time Maven downloads project and JavaFX dependencies. Automated CI validates builds and tests across Windows x64, Linux x64, macOS Apple Silicon (ARM64), and macOS Intel (x64).

### Get the source

```bash
git clone https://github.com/divyalgoli/MiniDB.git
cd MiniDB
```

You can also download the source archive from the [v1.2.1 release page](https://github.com/divyalgoli/MiniDB/releases/tag/v1.2.1).

## Run the test suite

```bash
mvn clean test
```

MiniDB 1.2.1 was verified locally on Windows with **436 tests: 435 passed, 0 failed, 0 errors, and 1 platform-conditional skip**.

## Run MiniDB Studio

From the project root:

```bash
mvn javafx:run
```

Maven compiles the project, resolves the JavaFX dependencies, and launches `com.minidb.gui.StudioLauncher`.

### Create or open a database in Studio

1. Start Studio with `mvn javafx:run`.
2. Choose **File → New Database...** (`Ctrl+N`) or use the **New Database** toolbar button to initialize a new `.db` file in a folder of your choice (outside the application install directory), **or** choose **File → Open Database...** (`Ctrl+O`) to open an existing `.db` file.
3. Creating a new database checks that no matching `.db`, `.wal`, or `.lock` file already exists and never silently overwrites existing files.
4. Browse tables in **Database Explorer** and select a table to inspect its schema.
5. Enter SQL in the **SQL Worksheet** and click **Run**.
6. View query output in **Results** and execution details in **Execution Messages**.

You can also initialize a database file from the CLI (see below) and later open it in Studio.

---

## Create a database using the CLI

The CLI can initialize a database file and execute SQL. From the project root:

```bash
mvn -q compile
java -cp target/classes com.minidb.cli.Main students.db
```

At the `minidb>` prompt, enter SQL statements one at a time:

```sql
CREATE TABLE students (
    id INT,
    name VARCHAR(50),
    marks DOUBLE
);

INSERT INTO students VALUES
    (1, 'Aarav', 85.5),
    (2, 'Riya', 92.0);

SELECT * FROM students;
.exit
```

After exiting the CLI, open `students.db` in MiniDB Studio.

> **File-lock note:** MiniDB uses an exclusive lock for an open database file. Close a database in the CLI or another MiniDB process before opening the same file in Studio.

## Run the CLI REPL

```bash
mvn -q compile
java -cp target/classes com.minidb.cli.Main minidb.db
```

SQL statements end with `;` and can span multiple lines. Type `.help` inside the REPL for available commands.

| CLI command | Description |
|---|---|
| `.help` | Show grouped command help |
| `.help <command>` | Show help for a specific command |
| `.tables` | List tables in sorted order |
| `.schema [table]` | Show columns and indexes for one table or all tables |
| `.history` | Show recent commands from the current REPL session |
| `!n` | Re-run history entry `n` |
| `.cancel` | Cancel unfinished multi-line input |
| `.exit` / `.quit` | Exit the REPL |

An open transaction is rolled back when the CLI exits or reaches end-of-input; it is never implicitly committed.

---

## Supported SQL

MiniDB implements a deliberately limited SQL subset. The following statements are supported in v1.2.1:

| Category | Supported statements |
|---|---|
| DDL | `CREATE TABLE`, `CREATE INDEX` |
| Insert | `INSERT INTO ... VALUES` |
| Query | `SELECT *` or expressions with `FROM` and optional `WHERE` |
| Update | `UPDATE ... SET ...` with optional `WHERE` |
| Delete | `DELETE FROM ...` with optional `WHERE` |
| Transactions | `BEGIN`, `COMMIT`, `ROLLBACK` |
| Savepoints | `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT` |

### Current SQL limitations

The following are **not supported** in v1.2.1:

- `JOIN` (including `INNER JOIN` and `LEFT JOIN`)
- `ORDER BY`, `GROUP BY`, `HAVING`, and aggregate functions such as `COUNT` or `SUM`
- `LIMIT`, `OFFSET`, subqueries, and multi-table queries
- `ALTER TABLE`, `DROP TABLE`, and `DROP INDEX`
- `PRIMARY KEY` and `FOREIGN KEY` constraints

MiniDB is an embedded, local database. It is not a network database server and does not provide a client/server protocol.

---

## Architecture

MiniDB separates the user interfaces from the database engine. The CLI and Studio both use the existing Java database APIs; the GUI does not replace the engine.

```text
                 +-----------------------+
                 |     User Interfaces   |
                 +-----------+-----------+
                             |
                 +-----------+-----------+
                 |                       |
          +------+-------+       +-------+--------+
          |  CLI / REPL  |       |  MiniDB Studio |
          +------+-------+       +-------+--------+
                 |                       |
                 |               +-------+--------+
                 |               | DatabaseSession|
                 |               | single worker  |
                 |               +-------+--------+
                 |                       |
                 +-----------+-----------+
                             |
                    +--------+--------+
                    |  Database API   |
                    +--------+--------+
                             |
          +------------------+------------------+
          |                  |                  |
   +------+-----+     +------+-------+    +-----+------+
   | SQL Engine |     | Transactions |    |  Catalog & |
   | Planner &  |     | Strict 2PL   |    | B+Tree     |
   | Execution  |     | WAL/Recovery |    | Indexes    |
   +------+-----+     +------+-------+    +-----+------+
          |                  |                  |
          +------------------+------------------+
                             |
                    +--------+--------+
                    | Storage Engine  |
                    | 4096-byte pages |
                    | Buffer Pool     |
                    | Disk Manager    |
                    +-----------------+
                             |
                       Local .db / .wal
```

### Main components

- **DiskManager:** Manages fixed-size 4096-byte pages using Java NIO `FileChannel` and `ByteBuffer`.
- **BufferPoolManager:** Caches pages and coordinates page access and eviction.
- **Slotted pages and TableHeap:** Store variable-length records and table data.
- **Catalog:** Maintains table and schema metadata.
- **B+Tree:** Provides persistent indexes.
- **SQL frontend and execution engine:** Tokenizes, parses, plans, optimizes, and executes the supported SQL subset.
- **Transaction manager and WAL:** Provide Strict Two-Phase Locking, logging, rollback, and crash recovery.
- **DatabaseSession:** Serializes Studio database operations on a dedicated worker thread so thread-bound transactions remain on the same thread and database work does not block the JavaFX UI thread.

---

## Storage and transaction notes

- Database files use fixed-size **4096-byte pages**.
- WAL-backed recovery runs when a database is opened.
- MiniDB uses exclusive database-file locking; do not open the same `.db` file simultaneously in multiple MiniDB sessions or processes.
- Studio asks how to handle an active transaction when closing or switching databases. It does not silently commit it.
- Studio Query History is session-only and is not persisted to disk.

---

## Project documentation

- [MiniDB Studio 1.2.1 Quick Start Guide](docs/MiniDB_Studio_1.2.1_Quick_Start_Guide.pdf)
- [Disk Manager](docs/disk-manager.md)
- [Buffer Pool Manager](docs/buffer-pool.md)
- [Slotted Pages and RID](docs/slotted-page.md)
- [Catalog, Tuples, and TableHeap](docs/catalog-and-tuples.md)
- [SQL Frontend, Planner, and Execution](docs/sql-execution.md)
- [B+Tree Indexing and Query Optimizer](docs/btree-and-optimizer.md)
- [Transactions, WAL, and Crash Recovery](docs/transactions-and-recovery.md)

## License

MiniDB is licensed under the [MIT License](LICENSE) (`Copyright (c) 2026 Divyal Goli`).

## Release

- **Current version:** `1.2.1`
- **Git tag:** [`v1.2.1`](https://github.com/divyalgoli/MiniDB/releases/tag/v1.2.1)
- **GitHub repository:** https://github.com/divyalgoli/MiniDB

For bug reports or feature requests, use [GitHub Issues](https://github.com/divyalgoli/MiniDB/issues).
