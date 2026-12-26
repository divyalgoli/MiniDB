package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import com.minidb.storage.SlottedPage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TxPageMutatorTest extends TxPageMutatorFixture {

    private static final long TIMEOUT_SECONDS = 10;

    /** A rejected call must not run the edit, log anything or touch the page. */
    private <T extends Throwable> T assertRejected(Class<T> type, TxPageMutator target, Transaction tx)
            throws IOException {
        long next = log.getNextLSN();
        T thrown = assertThrows(type, () -> target.mutate(tx, TABLE, pageId, scratch -> {
            throw new AssertionError("edit must not run");
        }));
        assertEquals(next, log.getNextLSN());
        return thrown;
    }

    @Test
    void rejectsCallsWithoutAnActiveOrMatchingTransaction() throws Exception {
        Transaction committed = beginWithLock();
        manager.commit(committed);
        assertRejected(TransactionException.class, mutator, committed);

        Transaction current = beginWithLock();
        assertRejected(TransactionException.class, mutator, committed);

        current.setState(TransactionState.ROLLING_BACK);
        assertRejected(TransactionException.class, mutator, current);
        current.setState(TransactionState.ACTIVE);
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
    }

    @Test
    void rejectsATransactionOwnedByAnotherThread() throws Exception {
        Transaction tx = beginWithLock();
        ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            Callable unbound = () -> mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1));
            assertInstanceOf(TransactionException.class, failureOn(other, unbound));
            Callable bound = () -> {
                manager.begin(true);
                return mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1));
            };
            assertInstanceOf(TransactionException.class, failureOn(other, bound));
        } finally {
            other.shutdownNow();
        }
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
    }

    private interface Callable extends java.util.concurrent.Callable<Object> {
    }

    private static Throwable failureOn(ExecutorService executor, Callable task) {
        Future<Object> result = executor.submit(task);
        return assertThrows(ExecutionException.class,
                () -> result.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause();
    }

    @Test
    void requiresAnExclusiveLockAndNeverAcquiresOne() throws IOException {
        Transaction tx = manager.begin(true);
        assertRejected(TransactionException.class, mutator, tx);
        assertTrue(locks.getHeldMode(tx.getId(), TABLE).isEmpty());

        manager.acquireSharedLock(tx, TABLE);
        assertRejected(TransactionException.class, mutator, tx);
        assertEquals(LockMode.SHARED, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
    }

    @Test
    void requiresAWalEnforcedPool() throws IOException {
        // A legacy pool has no log at all, so it is rejected at construction.
        assertThrows(IllegalStateException.class, () -> new TxPageMutator(
                new TransactionManager(log, locks), new BufferPoolManager(2, disk)));

        try (DiskManager empty = new DiskManager(tempDir.resolve("bootstrap.db"))) {
            BufferPoolManager bootstrap = BufferPoolManager.forBootstrap(2, empty, log);
            int id = bootstrap.newPage().getPageId();
            bootstrap.unpinPage(id, false);
            manager = new TransactionManager(log, locks);
            TxPageMutator target = new TxPageMutator(manager, bootstrap);
            Transaction tx = beginWithLock();
            assertRejected(IllegalStateException.class, target, tx);

            bootstrap.completeBootstrap();
            assertTrue(target.mutate(tx, TABLE, id, fill(0, 1, 1)).lsn().isPresent());
        }
    }

    @Test
    void requiresTheSameLogManagerInstance() throws IOException {
        try (LogManager otherLog = LogManager.open(tempDir.resolve("other.wal"))) {
            TransactionManager fresh = new TransactionManager(log, locks);
            assertThrows(IllegalStateException.class,
                    () -> new TxPageMutator(fresh, new BufferPoolManager(2, disk, otherLog)));
            new TxPageMutator(fresh, pool); // the rejected pool registered nothing
        }
    }

    @Test
    void rejectsAnUnusableLog() throws IOException {
        Transaction tx = beginWithLock();
        ops.nextWriteFailure = new IllegalStateException("Simulated");
        assertThrows(IllegalStateException.class, () -> log.appendBegin(99L));
        assertTrue(log.isUnusable());

        assertThrows(IllegalStateException.class, () -> mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1)));

        assertTrue(manager.isFailStop());
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
    }

    @Test
    void rejectsANullEdit() throws IOException {
        Transaction tx = beginWithLock();
        assertThrows(NullPointerException.class, () -> mutator.mutate(tx, TABLE, pageId, null));
    }

    @Test
    void rejectsNestedMutationAcrossMutatorsAndRecovers() throws Exception {
        TxPageMutator second = new TxPageMutator(new TransactionManager(log, locks), pool);
        Transaction tx = beginWithLock();
        for (TxPageMutator inner : new TxPageMutator[]{mutator, second}) {
            assertThrows(TransactionException.class, () -> mutator.mutate(tx, TABLE, pageId,
                    scratch -> inner.mutate(tx, TABLE, pageId, fill(0, 1, 1))));
        }
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
        assertTrue(mutator.mutate(tx, TABLE, pageId, fill(0, 1, 1)).lsn().isPresent());
    }

    @ParameterizedTest
    @CsvSource({"100,1", "100,50", "0,4096", "4095,1", "0,1"})
    void logsAndInstallsTheChangedSpan(int offset, int length) throws Exception {
        Transaction tx = beginWithLock();
        long previous = tx.getLastLSN();

        MutationResult<Void> result = mutator.mutate(tx, TABLE, pageId, fill(offset, length, 7));

        long lsn = result.lsn().orElseThrow();
        assertEquals(lsn, tx.getLastLSN());
        LogRecord record = log.readRecord(lsn);
        assertEquals(LogRecordType.PAGE_WRITE, record.type());
        assertEquals(tx.getId().value(), record.txnId());
        assertEquals(previous, record.prevLSN());
        assertEquals(pageId, record.pageId());
        assertEquals(offset, record.offset());
        assertArrayEquals(new byte[length], record.beforeImage());
        assertArrayEquals(Arrays.copyOfRange(imageWith(offset, length, 7), offset, offset + length),
                record.afterImage());

        Page page = pool.fetchPage(pageId);
        assertTrue(page.isDirty());
        assertEquals(lsn, page.getPageLSN());
        pool.unpinPage(pageId, false);
        assertArrayEquals(imageWith(offset, length, 7), pageImage());
        assertPageReleased();
    }

    @Test
    void separateChangesAreLoggedAsOneSpanWithTheUnchangedBytesBetween() throws IOException {
        Transaction tx = beginWithLock();
        mutator.mutate(tx, TABLE, pageId, fill(20, 30, 1));

        long lsn = mutator.mutate(tx, TABLE, pageId, scratch -> {
            scratch.getData()[10] = 2;
            scratch.getData()[60] = 3;
            return null;
        }).lsn().orElseThrow();

        LogRecord record = log.readRecord(lsn);
        assertEquals(10, record.offset());
        assertEquals(51, record.beforeImage().length);
        assertEquals(51, record.afterImage().length);
        assertEquals(0, record.beforeImage()[0]);
        assertEquals(1, record.beforeImage()[15]);
        assertEquals(1, record.afterImage()[15]);
        assertEquals(3, record.afterImage()[50]);
    }

    @Test
    void anUnchangedPageWritesNoRecordAndStaysClean() throws Exception {
        Transaction tx = beginWithLock();
        long last = tx.getLastLSN();
        long next = log.getNextLSN();

        MutationResult<String> result = mutator.mutate(tx, TABLE, pageId, scratch -> {
            scratch.getData()[0] = 1;
            scratch.getData()[0] = 0;
            scratch.markDirty();
            return "unchanged";
        });

        assertEquals("unchanged", result.value());
        assertEquals(OptionalLong.empty(), result.lsn());
        assertEquals(last, tx.getLastLSN());
        assertEquals(next, log.getNextLSN());
        Page page = pool.fetchPage(pageId);
        assertFalse(page.isDirty());
        assertEquals(Constants.INVALID_LSN, page.getPageLSN());
        pool.unpinPage(pageId, false);
        assertPageReleased();
    }

    @Test
    void aFailingEditLogsNothingAndReleasesEverything() throws Exception {
        Transaction tx = beginWithLock();
        long next = log.getNextLSN();
        for (Exception failure : new Exception[]{new IOException("edit"), new IllegalArgumentException("edit")}) {
            Exception thrown = assertThrows(Exception.class, () -> mutator.mutate(tx, TABLE, pageId, scratch -> {
                scratch.getData()[0] = 9;
                if (failure instanceof IOException io) {
                    throw io;
                }
                throw (RuntimeException) failure;
            }));
            assertSame(failure, thrown);
        }
        assertEquals(next, log.getNextLSN());
        assertEquals(TransactionState.ACTIVE, tx.getState());
        assertFalse(manager.isFailStop());
        assertArrayEquals(new byte[Constants.PAGE_SIZE], pageImage());
        assertPageReleased();
    }

    @Test
    void aSlottedPageCanBeEditedThroughTheScratchCopy() throws IOException {
        Transaction tx = beginWithLock();
        byte[] tuple = {1, 2, 3, 4};

        int slot = mutator.mutate(tx, TABLE, pageId, scratch ->
                SlottedPage.init(scratch).insertRecord(tuple).orElseThrow()).value();

        Page page = pool.fetchPage(pageId);
        page.lockRead();
        try {
            assertArrayEquals(tuple, SlottedPage.open(page).getRecord(slot).orElseThrow());
        } finally {
            page.unlockRead();
            pool.unpinPage(pageId, false);
        }
    }

    @Test
    void theLivePageIsUntouchedDuringTheEditAndByRetainedReferences() throws IOException {
        Transaction tx = beginWithLock();
        Page live = pool.fetchPage(pageId);
        AtomicReference<byte[]> retained = new AtomicReference<>();

        mutator.mutate(tx, TABLE, pageId, scratch -> {
            retained.set(scratch.getData());
            scratch.getData()[0] = 5;
            assertEquals(0, live.getData()[0]); // same thread, which holds the live write latch
            return null;
        });
        retained.get()[0] = 99;

        assertEquals(5, live.getData()[0]);
        pool.unpinPage(pageId, false);
    }

    @Test
    void aLatchedReaderSeesOnlyTheCompleteInstalledImage() throws Exception {
        CountDownLatch readerStarted = new CountDownLatch(1);
        AtomicReference<CompletableFuture<byte[]>> reader = new AtomicReference<>();
        TxPageMutator observed = newMutator(pool, (page, image, lsn) -> {
            reader.set(CompletableFuture.supplyAsync(() -> {
                readerStarted.countDown();
                page.lockRead();
                try {
                    return page.getData().clone();
                } finally {
                    page.unlockRead();
                }
            }));
            await(readerStarted);
            assertFalse(reader.get().isDone());
            page.installImage(image, lsn);
        });
        Transaction tx = beginWithLock();

        observed.mutate(tx, TABLE, pageId, fill(0, 4096, 4));

        assertArrayEquals(imageWith(0, 4096, 4), reader.get().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    @Test
    void theLogIsForcedBeforeAMutatedPageIsFlushed() throws IOException {
        Transaction tx = beginWithLock();
        long lsn = mutator.mutate(tx, TABLE, pageId, fill(0, 8, 6)).lsn().orElseThrow();
        assertTrue(log.getFlushedLSN() <= lsn, "mutation itself does not force the log");

        assertTrue(pool.flushPage(pageId));

        assertTrue(log.getFlushedLSN() > lsn);
        byte[] onDisk = new byte[Constants.PAGE_SIZE];
        disk.readPage(pageId, onDisk);
        assertArrayEquals(imageWith(0, 8, 6), onDisk);
    }

    @Test
    void aCheckpointWriterCannotEnterBetweenLoggingAndInstallation() throws Exception {
        CountDownLatch logged = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TxPageMutator paused = newMutator(pool, (page, image, lsn) -> {
            logged.countDown();
            await(release);
            page.installImage(image, lsn);
        });
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> mutation = executor.submit(() -> {
                Transaction tx = beginWithLock();
                return paused.mutate(tx, TABLE, pageId, fill(0, 1, 3));
            });
            await(logged);
            Future<byte[]> checkpoint = executor.submit(() -> manager.withCheckpointWriteLock(this::pageImage));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (!manager.hasQueuedCheckpointBarrierThreads()) {
                assertTrue(System.nanoTime() < deadline, "checkpoint writer never queued");
                Thread.onSpinWait();
            }
            assertFalse(checkpoint.isDone());

            release.countDown();

            assertEquals(3, checkpoint.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)[0]);
            mutation.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } catch (InterruptedException ex) {
            throw new AssertionError(ex);
        }
    }
}
