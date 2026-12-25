package com.minidb.tx;

import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.BeforeEach;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The mutator fixture with a manager that undoes physically. */
abstract class PhysicalUndoFixture extends TxPageMutatorFixture {

    @BeforeEach
    void wireUndo() {
        wire(pool, new PhysicalUndoHandler(pool, log));
    }

    void wire(BufferPoolManager target, UndoRecordHandler handler) {
        pool = target;
        manager = new TransactionManager(log, locks, 1L, handler);
        mutator = new TxPageMutator(manager, target);
    }

    long write(Transaction tx, int page, int offset, int length, int value) throws IOException {
        return mutator.mutate(tx, TABLE, page, fill(offset, length, value)).lsn().orElseThrow();
    }

    int newPageId() throws IOException {
        int id = pool.newPage().getPageId();
        pool.unpinPage(id, false);
        return id;
    }

    byte[] image(int page) throws IOException {
        Page pinned = pool.fetchPage(page);
        pinned.lockRead();
        try {
            return pinned.getData().clone();
        } finally {
            pinned.unlockRead();
            pool.unpinPage(page, false);
        }
    }

    /** Every record in the log, oldest first. */
    List<LogRecord> records() throws IOException {
        return new ArrayList<>(log.readRecordsFrom(LogSequenceNumber.INITIAL_LSN));
    }

    List<LogRecord> clrs() throws IOException {
        return records().stream().filter(r -> r.type() == LogRecordType.CLR).toList();
    }

    void assertFailStopped(Transaction tx) {
        assertEquals(TransactionState.ABORT_FAILED, tx.getState());
        assertTrue(manager.isFailStop());
        assertTrue(manager.isTransactionRegistered(tx.getId()));
        assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        assertTrue(manager.currentTransaction().isEmpty());
    }
}
