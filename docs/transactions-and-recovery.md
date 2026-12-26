# Transactions, Write-Ahead Logging & Crash Recovery

MiniDB implements ACID transactions, Write-Ahead Logging (WAL), Strict Two-Phase Locking (Strict 2PL), named savepoints, physical undo, and startup crash recovery in `com.minidb.tx`.

## 1. Write-Ahead Log Storage (`LogManager`, `WalHeader`, `LogRecord`)

- **Dual Header Region (`8192` bytes):** Two independent `40`-byte little-endian header slots reside at offsets `0` and `4096` (`MAGIC = "MWAL"`, `FORMAT_VERSION = 1`, `generation`, `firstLSN`, `checkpointLSN`, `reserved`, `crc32`). Startup selects the newer valid CRC-verified slot and repairs incomplete trailing bytes when a partial final write occurred.
- **Record Format (`40`-byte header + payload + `8`-byte trailer):** Every record carries `totalLength`, `lsn`, `prevLSN`, `txnId`, `type`, `pageId`, `payloadLength`, payload bytes, `crc32`, and `backLength` (`MIN_WAL_RECORD_SIZE = 48`, `MAX_WAL_RECORD_SIZE = 16 MiB`).
- **Record Types (`LogRecordType`):**
  - `1 = BEGIN`, `2 = COMMIT`, `3 = ABORT`, `4 = TX_END`
  - `5 = PAGE_ALLOCATE` (logged and forced via `LogManager.flushTo(lsn)` **before** extending `DiskManager`)
  - `6 = PAGE_WRITE` (byte-range `beforeImage` and `afterImage` within one `4096`-byte page)
  - `7 = CLR` (compensation record linking `undoNextLSN` directly to the undone record's `prevLSN`)
  - `8 = CHECKPOINT_END` (checkpoint payload layout supported by record encoding/analysis)

## 2. Transactions, Locking & Savepoints (`TransactionManager`, `LockManager`)

- **Thread-Bound Transactions (`Transaction`):** Explicit SQL transactions (`BEGIN`) and internal auto-commit transactions bind to the executing thread's `ThreadLocal`. Invalid state transitions (`COMMIT`, `ROLLBACK`, `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT` without an explicit active transaction, nested `BEGIN`, or use after fail-stop / `IN_DOUBT`) raise `TransactionException` or `IllegalStateException`.
- **Strict 2PL & Deadlock Detection (`LockManager`):** Manages `LockResource.CATALOG` and `LockResource.table(tableId)` in `SHARED` or `EXCLUSIVE` mode with upgrade priority and FIFO queueing for fresh requests. Before waiting, `LockManager` builds a Wait-For Graph; detected cycles throw `DeadlockException` and automatically roll back the victim transaction. All held locks are released together only after transaction completion (`unlockAll`).
- **Named Savepoints & Physical Undo (`PhysicalUndoHandler`):** Explicit transactions record named savepoints mapped to WAL LSNs (`SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`). Both full abort and savepoint rollback traverse the transaction undo chain backwards, emit one `CLR` before restoring each before-image, retain allocated page numbers (no file truncation on `PAGE_ALLOCATE` undo), and invoke `RollbackReconciler` callbacks before releasing Strict 2PL locks on full rollback.

## 3. WAL-Before-Data Mutation & Statement Coordination

- **`TxPageMutator`:** Acquires `checkpointBarrier.readLock()` and the live `Page` write latch, computes changes on a scratch page copy, appends `PAGE_WRITE` to `LogManager`, and installs `pageLSN`, dirty flag, and restored/modified bytes atomically. Failures after WAL publication transition the transaction to `IN_DOUBT` and fail-stop `TransactionManager` while retaining Strict 2PL locks.
- **`TxStatementCoordinator`:** Coordinates SQL reads and writes under one transaction boundary per statement:
  - **Reads (`executeRead`):** Acquires `TABLE [S]` before `tableStatementLock.readLock()` and holds `[S]` across full scan/index lookup/tuple fetch (`SeqScanOperator`, `IndexScanOperator`).
  - **Writes (`executeWrite`):** Acquires `TABLE [X]` before `tableStatementLock.writeLock()`, records a statement savepoint, executes both `TableHeap` and `IndexManager` updates inside one transaction, defers nested inner `rollbackTo` while statement locks remain held, and rolls back only the failed statement on recoverable errors inside explicit transactions.

## 4. Crash Recovery (`RecoveryManager`, `WalAnalyzer`)

On `Database.open()`, recovery executes **before** opening `Catalog` or `IndexManager`:

```text
Preflight -> WalAnalyzer (Analysis & Chain Validation) -> Redo -> Undo -> WAL & Pool Durability Force
```

1. **Preflight:** Validates disk availability, initial page count, and WAL/pool configuration.
2. **Analysis (`WalAnalyzer`):** Scans WAL records from `firstLSN`, validating transaction lifecycles, `prevLSN` continuity, `PAGE_ALLOCATE` ordering, and exact `CLR` `undoNextLSN` + before-image equivalence; classifies active or incomplete aborting transactions as losers.
3. **Redo:** Replays logged page allocations and `PAGE_WRITE` / `CLR` images deterministically into the buffer pool.
4. **Undo:** Processes all losers cleanly in descending LSN order, writing `ABORT` / `CLR` / `TX_END` records before forcing both the WAL (`logManager.flushTo`) and buffer pool (`flushAllPages` + `diskManager.flush`).

## 5. Known Boundaries & Limitations

- **No runtime WAL compaction/truncation:** `RecoveryManager` assumes uncompacted WAL history starting at `INITIAL_LSN = 8192`.
- **Fail-stop & table inconsistency:** Unrecoverable post-append/flush errors (`IN_DOUBT`, `ABORT_FAILED`, callback failures) enter fail-stop mode until database close and reopen (`RecoveryManager`). Failed `IndexManager` DML maintenance marks the affected table inconsistent until reopen verification completes.
