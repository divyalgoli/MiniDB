package com.minidb.tx;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Outcome of {@link TxPageMutator#mutate}.
 *
 * @param value the detached value returned by the {@link PageEdit}, possibly {@code null}
 * @param lsn   LSN of the {@code PAGE_WRITE} record, empty if the page did not change
 * @param <R>   type of the value
 */
public record MutationResult<R>(R value, OptionalLong lsn) {

    public MutationResult {
        Objects.requireNonNull(lsn, "lsn must not be null");
    }
}
