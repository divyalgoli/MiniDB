package com.minidb.tx;

import java.util.Objects;

/**
 * Strict two-phase lock compatibility modes.
 */
public enum LockMode {
    SHARED,
    EXCLUSIVE;

    public boolean isCompatibleWith(LockMode other) {
        Objects.requireNonNull(other, "other must not be null");
        return this == SHARED && other == SHARED;
    }
}
