# SQL Frontend, Planner & Execution Engine (Phase 4)

## Overview
Phase 4 adds an embedded SQL frontend, semantic binder/planner, Volcano-style query execution engine, and interactive CLI REPL on top of Phase 1–3 storage and catalog layers.

## Package Layering
```text
cli -> execution -> planner -> catalog -> storage -> common
            │          │
            └──────────┴──> sql (depends only on java.*)
```
`com.minidb.sql` defines `SqlType`, `Statement`, and `Expression` with zero imports from `catalog` or `storage`. `Planner` translates `SqlType` (`INT`, `BIGINT`, `DOUBLE`, `BOOLEAN`, `VARCHAR`) into `catalog.DataType` and binds literals/columns into `BoundExpression`.

## SQL Frontend (`com.minidb.sql`)
- **`Tokenizer`**: Single-pass lexer with 1-based line/column tracking, `--` single-line comments, `''`-escaped string literals, and operators.
- **`Parser`**: Recursive-descent parser supporting `CREATE TABLE`, `INSERT INTO` (positional or partial column lists, multi-row `VALUES`), `SELECT` (`*` or expressions, `WHERE`), `UPDATE`, and `DELETE`, with recursive unary `NOT`, `+`, `-` and canonicalization of `INTEGER -> SqlType.INT` and `BOOL -> SqlType.BOOLEAN`.

## Planner & Semantics (`com.minidb.planner`)
- **NULL inference:** Infers `NULL` types from target columns in `INSERT`/`UPDATE`, from the typed operand in comparisons/logical ops, allows untyped `NULL` in `IS [NOT] NULL`, and rejects untyped `NULL` in standalone contexts (`SELECT NULL`, `WHERE NULL`, `NULL = NULL`).
- **Numeric rules:** Parses `-9223372036854775808` cleanly as `BIGINT`; allows widening assignments (`INT -> BIGINT -> DOUBLE`) materialized explicitly via `BoundCast`; rejects narrowing assignments.
- **Projection schemas:** Preserves declared column names for `ColumnRefExpr`, generates `expression_N` for computed expressions, deduplicates duplicate names with `_2`, `_3` suffixes, and propagates `VARCHAR` lengths (`>= 1`) and nullability.
- **Plans:** Separates `LogicalPlan` from `PhysicalPlan` so Phase 5 optimization slots in cleanly.

## Execution Engine & CLI (`com.minidb.execution`, `com.minidb.cli`)
- **Row-producing `Operator`s:** `SeqScanOperator`, `FilterOperator`, and `ProjectOperator` (`open()`, `next()`, `close()`). `SELECT` drains operators into a materialized `QueryResult` and always closes child operators in `try/finally` (attaching secondary close exceptions via `addSuppressed`).
- **Statement Executors:** `CreateTableExecutor` (`DdlResult`), `InsertExecutor`, `UpdateExecutor`, and `DeleteExecutor` (`UpdateResult`). `InsertExecutor` and `UpdateExecutor` validate all tuples upfront; `UpdateExecutor` drains matching `(RID, Tuple)` pairs before mutating `TableHeap` (preventing the Halloween problem) and evaluates RHS expressions simultaneously against each original row.
- **Three-valued logic & checked arithmetic:** `ExpressionEvaluator` implements SQL 3VL (`AND`/`OR`/`NOT` short-circuiting), checked integer arithmetic (`Math.*Exact` + `MIN_VALUE / -1`), division-by-zero checks across all numeric types, and IEEE-754 SQL `DOUBLE` comparisons (`-0.0 = +0.0`, `NaN = NaN` is false).
- **`Database` & `Repl`:** `Database.close()` closes `BufferPoolManager` first and `DiskManager` only after buffer pool closure succeeds (allowing retry on failure). `Repl` supports multi-line SQL, ASCII tables, and `.help`, `.tables`, `.schema <table>`, `.exit`/`.quit`.
