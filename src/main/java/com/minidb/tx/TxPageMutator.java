package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.Page;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The logged path for changing an existing page inside a transaction. A change is made on a scratch
 * copy, logged as one {@code PAGE_WRITE} record, and only then installed in the live page.
 *
 * <p><strong>Lock order:</strong> transaction lock (already held by the caller), checkpoint read
 * barrier, buffer pool lock, page latch, log lock. The barrier is held from before the page is
 * pinned until after it is unpinned. The caller must not hold any page latch when calling
 * {@link #mutate}.
 *
 * <p><strong>Storage health:</strong> construction registers the pool's storage with the manager,
 * which takes one mutator and only before its first transaction. After the storage becomes
 * unavailable, mutations are refused and the manager reports no further commit as successful.
 *
 * <p><strong>Resource mapping:</strong> the mutator checks that the transaction holds the supplied
 * {@link LockResource} exclusively. It cannot tell whether that resource protects the page; choosing
 * the right resource is the caller's responsibility.
 *
 * <p><strong>Failures:</strong> a failure before the record is appended leaves the page unchanged,
 * and the transaction stays as the {@link TransactionManager} left it. Once the record has been
 * appended, any failure, including one while releasing the latch or pin, fail-stops the manager and
 * leaves the transaction {@code IN_DOUBT} with its locks held. The live page then holds either the
 * complete old image or the complete new one.
 */
public final class TxPageMutator {

    /** Installs a logged image. Replaced only by tests that inject failures. */
    @FunctionalInterface
    interface ImageInstaller {
        void install(Page page, byte[] image, long lsn);
    }

    /** Shared by all instances, so nesting is rejected across mutators too. */
    private static final ThreadLocal<Boolean> MUTATING = new ThreadLocal<>();

    private static final long NOT_APPENDING = -1L;

    private final TransactionManager txManager;
    private final BufferPoolManager pool;
    private final ImageInstaller installer;
    private final ReentrantLock allocationLock = new ReentrantLock();

    public TxPageMutator(TransactionManager txManager, BufferPoolManager pool) {
        this(txManager, pool, Page::installImage);
    }

    TxPageMutator(TransactionManager txManager, BufferPoolManager pool, ImageInstaller installer) {
        this.txManager = Objects.requireNonNull(txManager, "txManager must not be null");
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
        this.installer = Objects.requireNonNull(installer, "installer must not be null");
        if (pool.getWalController() != txManager.getLogManager()) {
            throw new IllegalStateException("Buffer pool and TransactionManager must share one LogManager");
        }
        // Throws if this manager already has storage, so a mutator can never be left ungated.
        txManager.registerStorageHealth(pool::isStorageAvailable);
    }

    /**
     * Applies {@code edit} to the page and logs the changed byte span. An edit that changes nothing
     * writes no record and leaves the page as it was.
     *
     * @param tx       the ACTIVE transaction bound to this thread
     * @param resource a resource {@code tx} holds exclusively; it is not acquired here
     * @param pageId   an existing page
     * @param edit     the change, subject to the rules of {@link PageEdit}
     * @throws TransactionException  if the transaction or lock precondition fails, or on nesting
     * @throws IllegalStateException if the pool is not WAL-enforced with this manager's log, the
     *                               manager or log is unusable, or the page's LSN is not below the
     *                               log's next LSN
     * @throws IOException           if fetching the page or appending the record fails, or the
     *                               edit throws it
     */
    public <R> MutationResult<R> mutate(Transaction tx, LockResource resource, int pageId, PageEdit<R> edit)
            throws IOException {
        if (MUTATING.get() != null) {
            throw new TransactionException("Nested page mutation is not allowed on one thread");
        }
        checkPreconditions(tx, resource, edit);

        MUTATING.set(Boolean.TRUE);
        try {
            return txManager.withCheckpointReadLock(() -> {
                // Again: storage may have been lost while waiting for the barrier.
                requireStorage();
                // lastLSN just before the append; allocated up front for the failure path.
                long[] appendBase = {NOT_APPENDING};
                try {
                    return mutatePinned(tx, pageId, edit, appendBase);
                } catch (Throwable failure) {
                    // An advanced lastLSN means the record is in the log.
                    if (appendBase[0] != NOT_APPENDING && tx.getLastLSN() != appendBase[0]) {
                        failStop(tx, failure);
                    }
                    throw failure;
                }
            });
        } finally {
            MUTATING.remove();
        }
    }

    /**
     * Allocates a new zeroed page with {@code PAGE_ALLOCATE} appended and forced to the WAL before
     * extending {@code DiskManager}.
     */
    public AllocationResult<Void> allocate(Transaction tx, LockResource resource) throws IOException {
        return allocate(tx, resource, scratch -> null);
    }

    /**
     * Allocates a new page (appending and forcing {@code PAGE_ALLOCATE} before extending disk) and
     * applies {@code initialEdit} as a logged {@code PAGE_WRITE}.
     */
    public <R> AllocationResult<R> allocate(Transaction tx, LockResource resource, PageEdit<R> initialEdit)
            throws IOException {
        if (MUTATING.get() != null) {
            throw new TransactionException("Nested page mutation is not allowed on one thread");
        }
        checkPreconditions(tx, resource, initialEdit);

        MUTATING.set(Boolean.TRUE);
        try {
            return txManager.withCheckpointReadLock(() -> {
                requireStorage();
                long[] allocAppendBase = {NOT_APPENDING};
                long[] allocLsnHolder = {Constants.INVALID_LSN};
                Page page;
                allocationLock.lock();
                try {
                    page = pool.newPageWithLog((newPageId, prevPageCount) -> {
                        allocAppendBase[0] = tx.getLastLSN();
                        long allocLsn = txManager.logPageAllocate(tx, newPageId, prevPageCount);
                        txManager.getLogManager().flushTo(allocLsn);
                        allocLsnHolder[0] = allocLsn;
                        return allocLsn;
                    });
                } catch (Throwable failure) {
                    if (allocAppendBase[0] != NOT_APPENDING && tx.getLastLSN() != allocAppendBase[0]) {
                        failStop(tx, failure);
                    }
                    throw failure;
                } finally {
                    allocationLock.unlock();
                }

                int newPageId = page.getPageId();
                long[] writeAppendBase = {NOT_APPENDING};
                Throwable failure = null;
                try {
                    MutationResult<R> editResult = mutateLatched(tx, page, newPageId, initialEdit, writeAppendBase);
                    return new AllocationResult<>(newPageId, allocLsnHolder[0], editResult.value(), editResult.lsn());
                } catch (Throwable t) {
                    failure = t;
                    if (writeAppendBase[0] != NOT_APPENDING && tx.getLastLSN() != writeAppendBase[0]) {
                        failStop(tx, t);
                    }
                    throw t;
                } finally {
                    try {
                        if (!pool.unpinPage(newPageId, false)) {
                            throw new IllegalStateException("Page " + newPageId + " lost its pin during allocation");
                        }
                    } catch (Throwable cleanup) {
                        if (writeAppendBase[0] != NOT_APPENDING && tx.getLastLSN() != writeAppendBase[0]) {
                            failStop(tx, cleanup);
                        }
                        rethrowUnlessSuppressed(failure, cleanup);
                    }
                }
            });
        } finally {
            MUTATING.remove();
        }
    }

    private void checkPreconditions(Transaction tx, LockResource resource, PageEdit<?> edit) {
        Objects.requireNonNull(tx, "tx must not be null");
        Objects.requireNonNull(resource, "resource must not be null");
        Objects.requireNonNull(edit, "edit must not be null");
        // Also rejects a fail-stopped manager, an unusable log and a non-ACTIVE transaction.
        if (txManager.requireActiveTransaction() != tx) {
            throw new TransactionException(
                    "Transaction " + tx.getId() + " is not the active transaction of the current thread");
        }
        if (txManager.getLockManager().getHeldMode(tx.getId(), resource).orElse(null) != LockMode.EXCLUSIVE) {
            throw new TransactionException(
                    "Transaction " + tx.getId() + " does not hold an EXCLUSIVE lock on " + resource);
        }
        if (!pool.isWalEnforced()) {
            throw new IllegalStateException("Page mutation requires a WAL-enforced buffer pool");
        }
        requireStorage();
    }

    private void requireStorage() {
        if (!pool.isStorageAvailable()) {
            throw new IllegalStateException("Page storage is unavailable");
        }
    }

    private <R> MutationResult<R> mutatePinned(
            Transaction tx, int pageId, PageEdit<R> edit, long[] appendBase) throws IOException {
        Page page = pool.fetchPage(pageId);
        Throwable failure = null;
        try {
            return mutateLatched(tx, page, pageId, edit, appendBase);
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            try {
                if (!pool.unpinPage(pageId, false)) {
                    throw new IllegalStateException("Page " + pageId + " lost its pin during mutation");
                }
            } catch (Throwable cleanup) {
                rethrowUnlessSuppressed(failure, cleanup);
            }
        }
    }

    private <R> MutationResult<R> mutateLatched(
            Transaction tx, Page page, int pageId, PageEdit<R> edit, long[] appendBase) throws IOException {
        page.lockWrite();
        Throwable failure = null;
        try {
            Page scratch = page.detachedCopy();
            R value;
            byte[] image;
            scratch.lockWrite();
            Throwable editFailure = null;
            try {
                value = edit.apply(scratch);
                // A separate array: whatever the edit retained cannot reach the live page.
                image = scratch.getData().clone();
            } catch (Throwable t) {
                editFailure = t;
                throw t;
            } finally {
                try {
                    scratch.unlockWrite();
                } catch (Throwable cleanup) {
                    rethrowUnlessSuppressed(editFailure, cleanup);
                }
            }

            byte[] current = page.getData();
            int first = Arrays.mismatch(current, image);
            if (first < 0) {
                return new MutationResult<>(value, OptionalLong.empty());
            }
            if (image.length != Constants.PAGE_SIZE) {
                throw new IllegalStateException("Replacement image has length " + image.length);
            }
            int end = Constants.PAGE_SIZE;
            while (current[end - 1] == image[end - 1]) {
                end--;
            }
            byte[] before = Arrays.copyOfRange(current, first, end);
            byte[] after = Arrays.copyOfRange(image, first, end);

            long pageLSN = page.getPageLSN();
            long nextLSN = txManager.getLogManager().getNextLSN();
            if (nextLSN <= pageLSN) {
                throw new IllegalStateException(
                        "Page " + pageId + " has pageLSN " + pageLSN + ", not below the next LSN " + nextLSN);
            }

            appendBase[0] = tx.getLastLSN();
            long lsn = txManager.logPageWrite(tx, pageId, first, before, after);
            // installImage rejects an LSN that does not advance pageLSN, before changing anything.
            installer.install(page, image, lsn);
            return new MutationResult<>(value, OptionalLong.of(lsn));
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            try {
                page.unlockWrite();
            } catch (Throwable cleanup) {
                rethrowUnlessSuppressed(failure, cleanup);
            }
        }
    }

    private void failStop(Transaction tx, Throwable failure) {
        try {
            txManager.failStopAfterLoggedMutation(tx);
        } catch (RuntimeException | Error ex) {
            failure.addSuppressed(ex);
        }
    }

    /** Keeps the original failure primary; with none, the cleanup failure is thrown. */
    static void rethrowUnlessSuppressed(Throwable original, Throwable cleanup) {
        if (original != null) {
            original.addSuppressed(cleanup);
        } else if (cleanup instanceof Error error) {
            throw error;
        } else {
            throw (RuntimeException) cleanup;
        }
    }
}
