package com.minidb.tx;

import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TxRuntimeTest extends TxRuntimeFixture {

    @Test
    void commitsAndPhysicallyRollsBack() throws IOException {
        Transaction committed = beginWithLock();
        write(committed, 0, 1);
        manager.commit(committed);
        Transaction rolledBack = beginWithLock();
        write(rolledBack, 0, 2);

        manager.rollback(rolledBack);

        assertEquals(TransactionState.COMMITTED, committed.getState());
        assertEquals(TransactionState.ABORTED, rolledBack.getState());
        assertEquals(1, byteAt(0));
    }

    @Test
    void startsAtTheRequestedTransactionId() throws IOException {
        TxRuntime runtime = TxRuntime.create(log, locks, pool, 40L);
        assertEquals(40L, runtime.manager().begin(true).getId().value());
    }

    @Test
    void rejectsMismatchedOrNonStrictConfiguration() throws IOException {
        assertThrows(NullPointerException.class, () -> TxRuntime.create(null, locks, pool, 1L));
        assertThrows(NullPointerException.class, () -> TxRuntime.create(log, null, pool, 1L));
        assertThrows(NullPointerException.class, () -> TxRuntime.create(log, locks, null, 1L));
        assertThrows(IllegalArgumentException.class, () -> TxRuntime.create(log, locks, pool, 0L));
        assertThrows(IllegalStateException.class,
                () -> TxRuntime.create(log, locks, new BufferPoolManager(2, disk), 1L));
        try (LogManager otherLog = LogManager.open(tempDir.resolve("other.wal"))) {
            assertThrows(IllegalStateException.class, () -> TxRuntime.create(otherLog, locks, pool, 1L));
        }
        try (DiskManager empty = new DiskManager(tempDir.resolve("bootstrap.db"))) {
            BufferPoolManager bootstrap = BufferPoolManager.forBootstrap(2, empty, log);
            assertThrows(IllegalStateException.class, () -> TxRuntime.create(log, locks, bootstrap, 1L));
        }
    }

    @Test
    void storageHealthIsRegisteredOnce() throws IOException {
        assertThrows(IllegalStateException.class, () -> new TxPageMutator(manager, pool));
        assertThrows(IllegalStateException.class, () -> manager.registerStorageHealth(() -> true));
        disk.close();
        assertThrows(TransactionException.class, () -> manager.commit(manager.begin(true)),
                "the original registration is still the one consulted");
    }

    @Test
    void storageHealthCannotBeRegisteredAfterATransactionHasBegun() throws IOException {
        TransactionManager late = new TransactionManager(log, locks);
        Transaction tx = late.begin(true);
        assertThrows(IllegalStateException.class, () -> new TxPageMutator(late, pool));
        late.commit(tx);

        assertThrows(IllegalStateException.class, () -> new TxPageMutator(late, pool));
        assertTrue(pool.isStorageAvailable());
    }
}
