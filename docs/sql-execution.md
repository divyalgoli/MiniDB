# SQL Frontend, Planner & Execution Engine

## Overview
MiniDB provides an embedded SQL frontend, semantic binder/planner, Volcano-style query execution engine, transactional statement coordinator, and interactive CLI REPL over transactional `Catalog`, `TableHeap`, and `BPlusTree` storage.

## Package Layering
```text
cli -> execution -> planner -> index / catalog -> tx / storage -> common
            │          │
            └──────────┴──> sql (depends only on java.*)
```
`com.minidb.sql` defines `SqlType`, `Statement`, and `Expression` with zero imports from `catalog`, `index`, `tx`, or `storage`. `Planner` translates `SqlType` (`INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `VARCHAR`) into `catalog.DataType` and binds literals/columns into `BoundExpression`.

## SQL Frontend (`com.minidb.sql`)
- **`Tokenizer`**: Single-pass lexer with 1-based line/column tracking, `--` single-line comments, `''`-escaped string literals, and operators. Keywords `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, and `TO` are reserved tokens.
- **`Parser`**: Recursive-descent parser supporting:
  - `CREATE TABLE`, `CREATE INDEX`
  - `INSERT INTO` (positional or partial column lists, multi-row `VALUES`), `SELECT` (`*` or expressions, `WHERE`), `UPDATE`, and `DELETE`
  - `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT <name>`, `ROLLBACK TO SAVEPOINT <name>`, and `RELEASE SAVEPOINT <name>`
  - Recursive unary `NOT`, `+`, `-` and canonicalization of `INTEGER -> SqlType.INT` and `BOOL -> SqlType.BOOLEAN`.

## Planner & Semantics (`com.minidb.planner`)
- **NULL inference:** Infers `NULL` types from target columns in `INSERT`/`UPDATE`, from the typed operand in comparisons/logical ops, allows untyped `NULL` in `IS [NOT] NULL`, and rejects untyped `NULL` in standalone contexts (`SELECT NULL`, `WHERE NULL`, `NULL = NULL`).
- **Numeric rules:** Parses `-9223372036854775808` cleanly as `BIGINT`; allows widening assignments (`INT -> BIGINT -> DOUBLE`) materialized explicitly via `BoundCast`; rejects narrowing assignments.
- **Projection schemas:** Preserves declared column names for `ColumnRefExpr`, generates `expression_N` for computed expressions, deduplicates duplicate names with `_2`, `_3` suffixes, and propagates `VARCHAR` lengths (`>= 1`) and nullability.
- **Plans:** Separates `LogicalPlan` from `PhysicalPlan` so Phase 5 optimization slots in cleanly.

## Execution Engine & CLI (`com.minidb.execution`, `com.minidb.cli`)
- **Row-producing `Operator`s:** `SeqScanOperator`, `IndexScanOperator`, `FilterOperator`, and `ProjectOperator` (`open()`, `next()`, `close()`). `SELECT` executes inside `TxStatementCoordinator.executeRead(...)`, holding `LockResource.table(tableId) [S]` and `tableStatementLock.readLock()` across the full `open() -> next()* -> close()` lifecycle while materializing `QueryResult`. In WAL mode, `IndexScanOperator` and `TableHeap.iterator()` enforce an active transaction bound to the executing thread throughout iteration.
- **Statement Executors & Atomicity:** `CreateTableExecutor`, `CreateIndexExecutor`, `InsertExecutor`, `UpdateExecutor`, and `DeleteExecutor` coordinate heap and index changes within a single transaction boundary (`TxStatementCoordinator.executeWrite` for DML; `Catalog`/`IndexManager` transaction coordination for DDL). Standalone statements run in auto-commit transactions; explicit `BEGIN` transactions reuse the bound transaction, establish statement-level savepoints so recoverable statement failures roll back only the failed statement while keeping the transaction `ACTIVE`, and reject operations once fail-stop or `IN_DOUBT` occurs.
- **Three-valued logic & checked arithmetic:** `ExpressionEvaluator` implements SQL 3VL (`AND`/`OR`/`NOT` short-circuiting), checked integer arithmetic (`Math.*Exact` + `MIN_VALUE / -1`), division-by-zero checks across all numeric types, and IEEE-754 SQL `DOUBLE` comparisons (`-0.0 = +0.0`, `NaN = NaN` is false).
- **`Database` & `Repl`:** `Database.open()` opens `DiskManager` and `LogManager`, creates the strict WAL `BufferPoolManager`, runs `RecoveryManager.recover(...)`, creates `TxRuntime`, and opens `Catalog` and `IndexManager`, unwinding already-opened resources on startup failure. `Database.close()` enforces `TransactionManager.beginShutdown()` (rejecting normal close while active transactions exist), closes `BufferPoolManager`, `IndexManager`, `LogManager`, and `DiskManager` in order (preserving retryability on flush failures and fail-stop discard teardown when fail-stopped). `Repl` supports multi-line SQL, ASCII tables, transaction error reporting, and `.help`, `.tables`, `.schema <table>`, `.exit`/`.quit`.
