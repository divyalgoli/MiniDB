package com.minidb.tx;

import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.BeforeEach;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The mutator fixture running on a {@link TxRuntime}. */
abstract class TxRuntimeFixture extends TxPageMutatorFixture {

    @BeforeEach
    void startRuntime() {
        useRuntime(pool);
    }

    void useRuntime(BufferPoolManager target) {
        TxRuntime runtime = TxRuntime.create(log, locks, target, 1L);
        pool = target;
        manager = runtime.manager();
        mutator = runtime.mutator();
    }

    long write(Transaction tx, int offset, int value) throws IOException {
        return mutator.mutate(tx, TABLE, pageId, fill(offset, 4, value)).lsn().orElseThrow();
    }

    /** Loses the data channel for real: an interrupted read closes it. */
    void loseDisk() {
        boolean wasInterrupted = Thread.interrupted();
        Thread.currentThread().interrupt();
        try {
            disk.readPage(pageId, new byte[4096]);
            throw new AssertionError("interrupted read should fail");
        } catch (ClosedByInterruptException expected) {
            Thread.interrupted();
            assertTrue(disk.isClosed());
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    long count(LogRecordType type) throws IOException {
        return records().stream().filter(r -> r.type() == type).count();
    }

    /** Every record written so far; only for a log that is still usable. */
    List<LogRecord> records() throws IOException {
        return log.readRecordsFrom(LogSequenceNumber.INITIAL_LSN);
    }

    /** Lock, registration and thread binding after a transaction that could not finish. */
    void assertStuck(Transaction tx, TransactionState state) {
        assertEquals(state, tx.getState());
        assertTrue(manager.isFailStop());
        assertTrue(manager.isTransactionRegistered(tx.getId()));
        assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        assertTrue(manager.currentTransaction().isEmpty());
    }

    /** Reads the cache, which outlives the data channel. */
    byte byteAt(int offset) throws IOException {
        Page page = pool.fetchPage(pageId);
        page.lockRead();
        try {
            return page.getData()[offset];
        } finally {
            page.unlockRead();
            pool.unpinPage(pageId, false);
        }
    }
}
