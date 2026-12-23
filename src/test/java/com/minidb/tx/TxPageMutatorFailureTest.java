package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolFullException;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TxPageMutatorFailureTest extends TxPageMutatorFixture {

    private void assertFailStopped(Transaction tx) {
        assertEquals(TransactionState.IN_DOUBT, tx.getState());
        assertTrue(manager.isFailStop());
        assertTrue(manager.isTransactionRegistered(tx.getId()));
        assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        assertTrue(manager.currentTransaction().isEmpty());
        assertThrows(IllegalStateException.class, () -> manager.begin(true));
    }

    @Test
    void aCleanAppendFailureIsRecoverable() throws Exception {
        Transaction tx = beginWithLock();
        long last = tx.getLastLSN();
        IOException failure = new IOException("Simulated write failure");
        ops.nextWriteFailure = failure;

        assertSame(failure, assertThrows(IOException.class,
                () -> mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1))));

        assertFalse(log.isUnusable());
        assertFalse(manager.isFailStop());
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertEquals(last, tx.getLastLSN());
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
        assertTrue(mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1)).lsn().isPresent());
    }

    @ParameterizedTest
    @CsvSource({"io", "runtime", "error"})
    void anUncertainAppendFailureLeavesThePageAndFailStops(String kind) throws Exception {
        Transaction tx = beginWithLock();
        long last = tx.getLastLSN();
        Throwable failure = failure(kind);
        ops.nextWriteFailure = failure;
        ops.failTruncate = true; // only reached on the IOException path

        assertSame(failure, assertThrows(Throwable.class,
                () -> mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1))));

        assertTrue(log.isUnusable());
        assertEquals(last, tx.getLastLSN());
        assertFailStopped(tx);
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
    }

    @ParameterizedTest
    @CsvSource({"runtime,false", "error,false", "runtime,true", "error,true"})
    void anInstallFailureAfterLoggingFailStopsWithAWholeImage(String kind, boolean afterInstall)
            throws Exception {
        Transaction tx = beginWithLock();
        long begin = tx.getLastLSN();
        Throwable failure = failure(kind);
        TxPageMutator failing = new TxPageMutator(manager, pool, (page, image, lsn) -> {
            if (afterInstall) {
                page.installImage(image, lsn);
            }
            sneaky(failure);
        });

        assertSame(failure, assertThrows(Throwable.class,
                () -> failing.mutate(tx, TABLE, pageId, fill(0, 4096, 2))));

        assertFailStopped(tx);
        assertEquals(LogRecordType.PAGE_WRITE, log.readRecord(tx.getLastLSN()).type());
        assertEquals(begin, log.readRecord(tx.getLastLSN()).prevLSN());
        assertArrayEquals(afterInstall ? imageWith(0, 4096, 2) : new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
    }

    @Test
    void aLatchReleaseFailureAfterLoggingFailStopsAndStillUnpins() throws Exception {
        Transaction tx = beginWithLock();
        TxPageMutator breaking = new TxPageMutator(manager, pool, (page, image, lsn) -> {
            page.installImage(image, lsn);
            page.unlockWrite();
        });

        assertThrows(IllegalMonitorStateException.class,
                () -> breaking.mutate(tx, TABLE, pageId, fill(0, 1, 2)));

        assertFailStopped(tx);
        assertPageReleased();
    }

    @Test
    void aLostPinAfterLoggingFailStops() throws Exception {
        Transaction tx = beginWithLock();
        TxPageMutator breaking = new TxPageMutator(manager, pool, (page, image, lsn) -> {
            page.installImage(image, lsn);
            pool.unpinPage(pageId, false);
        });

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> breaking.mutate(tx, TABLE, pageId, fill(0, 1, 2)));

        assertTrue(thrown.getMessage().contains("lost its pin"));
        assertFailStopped(tx);
        assertPageReleased();
    }

    @Test
    void theInstallFailureStaysPrimaryWhenCleanupAlsoFails() throws Exception {
        Transaction tx = beginWithLock();
        InternalError failure = new InternalError("install");
        TxPageMutator breaking = new TxPageMutator(manager, pool, (page, image, lsn) -> {
            page.unlockWrite();
            throw failure;
        });

        assertSame(failure, assertThrows(InternalError.class,
                () -> breaking.mutate(tx, TABLE, pageId, fill(0, 1, 2))));

        assertEquals(1, failure.getSuppressed().length);
        assertInstanceOf(IllegalMonitorStateException.class, failure.getSuppressed()[0]);
        assertFailStopped(tx);
        assertPageReleased();
    }

    @Test
    void anLsnRegressionIsDetectedBeforeAnythingIsLogged() throws Exception {
        Transaction tx = beginWithLock();
        Page page = pool.fetchPage(pageId);
        page.lockWrite();
        page.setPageLSN(Long.MAX_VALUE - 1);
        page.unlockWrite();
        pool.unpinPage(pageId, false);
        long next = log.getNextLSN();

        assertThrows(IllegalStateException.class, () -> mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1)));

        assertEquals(next, log.getNextLSN());
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
    }

    @Test
    void aFullPoolIsReportedWithoutFailStop() throws IOException {
        Transaction tx = beginWithLock();
        BufferPoolManager small = new BufferPoolManager(1, disk, log);
        small.newPage(); // the only frame stays pinned
        TxPageMutator target = new TxPageMutator(manager, small);

        assertThrows(BufferPoolFullException.class,
                () -> target.mutate(tx, TABLE, pageId, fill(0, 1, 1)));

        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
    }

    private static Throwable failure(String kind) {
        return switch (kind) {
            case "io" -> new IOException("Simulated");
            case "runtime" -> new IllegalStateException("Simulated");
            case "error" -> new InternalError("Simulated");
            default -> throw new IllegalArgumentException(kind);
        };
    }

    private static void sneaky(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        throw (Error) failure;
    }
}
