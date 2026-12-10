# DiskManager & Storage Layout (Phase 1)

## Overview
`com.minidb.storage.DiskManager` is the lowest persistence layer in MiniDB. It treats a single binary `.db` file as an array of fixed-size **4096-byte** (`Constants.PAGE_SIZE`) pages addressed by zero-based integer identifiers (`pageId`).

## Binary File Layout
- **Page size:** `4096` bytes (`Constants.PAGE_SIZE`)
- **Page offset:** `(long) pageId * Constants.PAGE_SIZE`
- **File size invariant:** `fileSize == (long) pageCount * 4096`
  - When opening an existing `.db` file, `DiskManager` checks `channel.size() % Constants.PAGE_SIZE == 0`. Any non-zero remainder is rejected with `IOException` to fail fast on truncated or corrupted files.

## Core Operations
- **`new DiskManager(Path dbPath)`**
  - Creates missing parent directories if needed and opens the file via `FileChannel.open(dbPath, CREATE, READ, WRITE)`.
  - Computes initial `pageCount = (int) (channel.size() / Constants.PAGE_SIZE)`.
- **`allocatePage()`**
  - Assigns `pageId = pageCount`, writes a zero-filled 4096-byte `ByteBuffer` at `pageOffset(pageId)`, and increments `pageCount`.
  - Writing zeros immediately guarantees `getPageCount()` and physical file size stay synchronized across close/reopen even before user data is written to that page.
- **`readPage(int pageId, byte[] pageData)` / `writePage(int pageId, byte[] pageData)`**
  - Wraps `pageData` in `ByteBuffer.wrap(pageData)` and loops on positional `FileChannel.read(buf, pos)` / `FileChannel.write(buf, pos)` until all 4096 bytes are transferred (handling partial OS I/O).
  - Rejects out-of-range `pageId` (`< 0` or `>= pageCount`) and buffers whose length is not `4096` with `IllegalArgumentException`.
- **`flush()`**
  - Calls `channel.force(true)` to flush both data and file metadata to disk.
- **`close()`**
  - Idempotently closes the underlying `FileChannel`; subsequent I/O calls throw `IllegalStateException`.

## Concurrency & Scope Notes (Phase 1)
- Public I/O and state-mutating methods are `synchronized` to keep `pageCount`, `closed`, and file extension consistent across callers.
- Page caching, eviction, free-list page reuse, and slotted-record layouts are intentionally deferred to **Phase 2** (`BufferPoolManager` and `SlottedPage`).
