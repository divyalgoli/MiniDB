# Slotted Pages & RID (Phase 2)

## Overview
`com.minidb.storage.SlottedPage` implements a variable-length record layout inside each 4096-byte `Page` using explicit `ByteOrder.LITTLE_ENDIAN` encoding, paired with immutable `com.minidb.common.RID(int pageId, int slotId)` identifiers.

## 4096-Byte Binary Layout
```text
Offset 0                                                                 4095
+------------------+--------------------------+------------+------------------+
| Page Header      | Slot Directory (grows ->)| Free Space | <- Record Bytes  |
| (16 bytes)       | (8 bytes per slot)       |            | (grows backward) |
+------------------+--------------------------+------------+------------------+
```

### Header (`16` bytes)
| Offset | Type | Field | Description |
| :--- | :--- | :--- | :--- |
| `0..3` | `int` | `nextPageId` | Next page link (`-1` default; used by Phase 3 `TableHeap`) |
| `4..7` | `int` | `prevPageId` | Previous page link (`-1` default) |
| `8..11` | `int` | `slotCount` | Number of entries in the slot directory |
| `12..15` | `int` | `freeSpacePointer` | Lowest byte offset occupied by record payloads (`4096` initially) |

### Slot Directory (`8` bytes per slot at `16 + slotId * 8`)
| Offset | Type | Field | Description |
| :--- | :--- | :--- | :--- |
| `0..3` | `int` | `offset` | Payload byte offset (`0` when deleted) |
| `4..7` | `int` | `length` | Payload length in bytes (`> 0` active, `-1` deleted tombstone) |

## Integrity & Space Management
- **Canonical tombstones:** Deleted slots always have `offset = 0` and `length = -1`. Any other combination (`length == 0`, `length < -1`, or tombstone `offset != 0`) is rejected as corrupted.
- **Validation:** `SlottedPage.open` and structural operations validate `slotCount >= 0`, `16 + slotCount * 8 <= freeSpacePointer <= 4096`, active payload bounds, and non-overlapping active intervals before copying bytes.
- **Dynamic capacity:** Available space is computed dynamically from `freeSpacePointer - (16 + slotCount * 8)` plus reclaimable dead payload bytes (`(4096 - freeSpacePointer) - sum(activeLengths)`).
- **Safe compaction & stable `RID`s:** Compaction uses a temporary `byte[4096]` buffer to pack active payloads toward `4096` without overlapping memory moves. Active `slotId`s are never renumbered during deletion, slot reuse, compaction, or `updateRecord`.
- **Updates:** `updateRecord(slotId, newData)` updates in-place when smaller/equal, uses contiguous free space when larger, or compacts via a temporary buffer if reclaiming dead bytes + the old record's bytes makes room; if insufficient space exists, it returns `false` without altering the original record.
- **Dirty marking:** `init` and all mutating `SlottedPage` methods call `page.markDirty()` while the caller holds `page.lockWrite()`.
