package com.minidb.tx;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Outcome of {@link TxPageMutator#allocate}.
 *
 * @param pageId   zero-based identifier of the newly allocated page
 * @param allocLSN LSN of the durable {@code PAGE_ALLOCATE} record
 * @param value    the detached value returned by the initial {@link PageEdit}, possibly {@code null}
 * @param writeLSN LSN of the initial {@code PAGE_WRITE} record, empty if no bytes were modified
 * @param <R>      type of the value
 */
public record AllocationResult<R>(int pageId, long allocLSN, R value, OptionalLong writeLSN) {

    public AllocationResult {
        if (pageId < 0) {
            throw new IllegalArgumentException("pageId must be >= 0, got " + pageId);
        }
        if (!LogSequenceNumber.isValid(allocLSN)) {
            throw new IllegalArgumentException("allocLSN must be a valid LSN, got " + allocLSN);
        }
        Objects.requireNonNull(writeLSN, "writeLSN must not be null");
    }
}
