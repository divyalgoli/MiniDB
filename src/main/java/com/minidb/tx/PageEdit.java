package com.minidb.tx;

import com.minidb.storage.Page;

import java.io.IOException;

/**
 * A change to one page, made on a private scratch copy by {@link TxPageMutator#mutate}.
 *
 * <p>The scratch page is borrowed for the duration of {@link #apply} only, on the calling thread,
 * with its write latch already held. The callback must leave that latch as it found it, and must
 * not:
 * <ul>
 *   <li>capture or modify the original live page, or modify any other live page;</li>
 *   <li>call the buffer pool, transaction manager or log manager, or perform external I/O;</li>
 *   <li>retain the scratch page or anything referring to it, or hand it to another thread.</li>
 * </ul>
 *
 * <p>The returned value must not expose the scratch page, its array, a {@code ByteBuffer} over it,
 * or a slotted-page or B+Tree view of it. Only detached results may escape, such as slot IDs,
 * booleans, immutable metadata or independent byte copies.
 *
 * <p>Java cannot enforce these rules. The live page only ever receives a separate clone of the
 * scratch bytes, so a retained scratch reference cannot change it.
 *
 * @param <R> type of the detached result
 */
@FunctionalInterface
public interface PageEdit<R> {
    R apply(Page scratch) throws IOException;
}
