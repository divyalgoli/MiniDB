# Data Types, Tuples, TableHeap & Persistent Catalog (Phase 3)

## Overview
Phase 3 builds typed relational storage on top of Phase 1 (`DiskManager`) and Phase 2 (`BufferPoolManager`, `SlottedPage`, `RID`) without modifying the underlying 4096-byte page format or adding external dependencies.

## Data Types, Values & Schemas
- **`DataType`**: Permanent binary type codes (`INT=1`, `BIGINT=2`, `DOUBLE=3`, `BOOLEAN=4`, `VARCHAR=5`) decoded via `DataType.fromCode(byte)`. Enum ordinals are never persisted.
- **`Value`**: Immutable typed wrapper supporting SQL `NULL` while preserving `DataType`. `DOUBLE` uses consistent total IEEE-754 ordering (`Double.compare`, `Double.hashCode`, with `-0.0 < +0.0` and `NaN` ordered above `+Infinity`).
- **`Utf8Codec`**: Strict UTF-8 encoder/decoder (`CodingErrorAction.REPORT`) rejecting invalid UTF-16 surrogates on encode and malformed UTF-8 byte sequences on decode.
- **`Column` & `Schema`**: Structural equality (`equals`/`hashCode`) normalizes column names case-insensitively (`Locale.ROOT`) while preserving order, data types, max lengths, and nullability. `Schema.toBytes()` / `fromBytes()` uses little-endian binary encoding.

## Tuple Binary Format (`Tuple`)
Each `Tuple` retains its immutable `Schema` and serializes in little-endian order as:
```text
+-----------------------+-----------------------------------+
| Null Bitmap           | Non-null Field Payloads (0 .. N-1)|
| ceil(N / 8) bytes     | (omitted for NULL columns)        |
+-----------------------+-----------------------------------+
```
Deserialization validates non-zero padding bits in the null bitmap, NOT NULL constraints, `BOOLEAN` values (`0` or `1`), `VARCHAR` bounds before allocation, strict UTF-8, and exact buffer consumption. Single-page records are limited to `TableHeap.MAX_TUPLE_BYTES` (`4072` bytes).

## TableHeap & Page Chain Integrity
- **`TableHeap`**: Manages a doubly-linked chain of `SlottedPage`s starting at `firstPageId`, holding at most **1 pinned page** at any time (`BufferPoolManager` capacity `>= 1` supported).
- **Tail-append allocation:** `insertTuple` appends to `lastPageId` and allocates/initializes/populates any new tail page *before* linking `oldTail.nextPageId`. Deleting rows on earlier pages is not revisited by `insertTuple` in Phase 3 (deferred until a Free Space Map is added).
- **Chain & RID validation:** `TableHeap.open` and `TableIterator` verify `prevPageId`/`nextPageId` links and reject cycles. `TableHeap` tracks its claimed page IDs and rejects foreign `RID`s belonging to other tables or catalog pages.
- **Relocated update rollback & fail-stop:** If `updateTuple` relocates a tuple to a new page/slot and deleting the original `RID` fails, `TableHeap` performs a best-effort rollback delete of the relocated `RID`; if rollback also fails, the `TableHeap` enters a fail-stop `unusable` state.
- **Iteration (`TableIterator`):** Uses per-page snapshot batches under `tableLock` so pins and latches are never held across `hasNext()`/`next()`.

## Persistent Catalog & Bootstrap (`Catalog`)
- **Page 0 (`CATALOG_META_PAGE_ID = 0`):** Fixed little-endian header storing `MAGIC` (`0x4D494E49`), `FORMAT_VERSION` (`1`), `nextTableId` (guarded against `Integer.MAX_VALUE` overflow), `catalogHeapFirstPageId`, and `tableCount`.
- **Internal Catalog `TableHeap` (`CATALOG_SCHEMA`):** Stores `TableMetadata` rows (`table_id INT`, `table_name VARCHAR(128)`, `first_page_id INT`, `schema_b64 VARCHAR(3927)`), bounded within the `4072`-byte record limit (`17 + 128 + 3927 = 4072`).
- **Global Physical Page Ownership (`PageOwnershipRegistry`):** Shared across Page `0`, `catalogHeap`, and every user `TableHeap` to reject overlapping page IDs or shared chains during `Catalog.open()` and runtime growth.
- **Persistence & Fail-Stop (No WAL in Phase 3):** `Catalog.createTable` creates the user `TableHeap`, inserts into `catalogHeap`, flushes `BufferPoolManager` and `DiskManager`, updates Page `0`, flushes Page `0` and `DiskManager`, and only then updates in-memory maps. Any failure after catalog metadata insertion marks `Catalog` `unusable` (fail-stop); `Catalog.open` strictly rejects header/record count mismatches or corrupt metadata because crash recovery is deferred to Phase 6.

## Lock Ordering
```text
Catalog.catalogLock -> TableHeap.tableLock -> BufferPoolManager.poolLock -> Page.latch -> DiskManager
```
Every page latch and buffer pin is released in `finally` blocks; `BufferPoolManager` methods are never called while holding a `Page` latch.
