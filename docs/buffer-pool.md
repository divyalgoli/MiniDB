# Buffer Pool Manager (Phase 2)

## Overview
`com.minidb.storage.BufferPoolManager` manages a fixed-capacity pool of 4096-byte `Page` frames in memory on top of `DiskManager`, reducing direct disk I/O while keeping page eviction, flushing, and pin counts consistent across concurrent callers.

## Components
- **`Page`**: Holds a `byte[4096]` buffer, `pageId`, `pinCount`, `volatile boolean dirty`, and a `ReentrantReadWriteLock`.
- **`LruReplacer`**: Tracks unpinned frame IDs (`pinCount == 0`) in a `LinkedHashSet<Integer>` for O(1) `pin`, `unpin`, `peekVictim`, and `victim` operations.
- **`BufferPoolFullException`**: Unchecked exception thrown by `fetchPage` (cache miss) and `newPage` when every frame is pinned.

## Page Reference Lifecycle
1. Borrow a `Page` via `fetchPage(pageId)` or `newPage()` (which increments `pinCount`).
2. Acquire `page.lockRead()` for reads or `page.lockWrite()` for writes.
3. Mutators **must** call `page.markDirty()` while holding `page.lockWrite()` before calling `page.unlockWrite()`.
4. Release the latch, then release the pin via `unpinPage(pageId, isDirty)`.
5. **Never** access or latch a `Page` reference after releasing your pin; once `pinCount == 0`, the frame may be evicted and reassigned at any time.

## Concurrency & Lock Ordering
Strict global acquisition order prevents deadlocks and torn flushes:
```text
BufferPoolManager.poolLock -> Page.latch (readLock/writeLock) -> DiskManager
```
- **Caller invariant:** Never call any `BufferPoolManager` method while holding a `Page` latch.
- **Safe flushing:** `flushPage`, `flushAllPages`, and dirty-victim eviction acquire `frame.lockRead()` **before** inspecting `frame.isDirty()`, forcing any concurrent writer holding `frame.lockWrite()` to complete its mutation and call `markDirty()` first. `dirty` is cleared only after `DiskManager.writePage` succeeds.

## Failure-Safe Eviction & LRU Preservation
- On a `fetchPage` cache miss, `BufferPoolManager` peeks the candidate frame (`freeList.peekFirst()` or `replacer.peekVictim()`) and reads the target page from `DiskManager` into a staging `byte[4096]` buffer **before** modifying the victim frame, `pageTable`, or `LruReplacer`.
- If either `DiskManager.readPage` or dirty-victim `DiskManager.writePage` throws, the previous cached page and its **exact original LRU position** remain intact.

## Lifecycle & Deletion Scope
- **`close()`**: Checks under `poolLock` that no frame has `pinCount > 0` (otherwise throws `IllegalStateException`), flushes all dirty pages, calls `diskManager.flush()`, and marks `closed = true` only after flushing succeeds (so `IOException` leaves the manager open and retryable). Calling `close()` again is a no-op. `BufferPoolManager` **never** closes the injected `DiskManager`.
- **`deletePage(pageId)`**: Removes an unpinned page from the in-memory pool and discards any dirty cached data without writing to disk. Reclaiming or shrinking deleted disk pages in the `.db` file is intentionally deferred to a later phase.
