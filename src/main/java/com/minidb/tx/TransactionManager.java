package com.minidb.tx;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;

/**
 * Coordinates WAL-backed transaction lifecycles, Strict 2PL lock acquisition with deterministic
 * deadlock victim rollback, savepoint ancestry validation, CLR-aware UNDO, and fair checkpoint
 * barrier protection.
 */
public final class TransactionManager {

    @FunctionalInterface
    public interface WalOperation<T> {
        T run() throws IOException;
    }

    /** Returns the LSN unboxed, so nothing allocates between an append and {@code lastLSN}. */
    @FunctionalInterface
    private interface LsnAppend {
        long run() throws IOException;
    }

    private static final class InvalidSavepointException extends RuntimeException {
        private InvalidSavepointException(String message) {
            super(message);
        }
    }

    private record PreflightSummary(boolean containsPhysicalMutation, boolean containsCompensation) {
        /** Whether pages were changed, including changes since compensated in the cache. */
        boolean changedPages() {
            return containsPhysicalMutation || containsCompensation;
        }
    }

    private final LogManager logManager;
    private final LockManager lockManager;
    private final UndoRecordHandler undoHandler;
    private final AtomicLong nextTxnId;
    private final ConcurrentHashMap<Long, Transaction> activeTransactions = new ConcurrentHashMap<>();
    private final ThreadLocal<Transaction> currentSessionTx = new ThreadLocal<>();
    private final ThreadLocal<Integer> deferredStatementRollbackDepth = ThreadLocal.withInitial(() -> 0);
    private final ReentrantReadWriteLock checkpointBarrier = new ReentrantReadWriteLock(true);

    private volatile boolean failStop = false;

    private final Object healthRegistration = new Object();
    private boolean transactionsStarted; // guarded by healthRegistration
    private int pendingBegins; // guarded by healthRegistration
    private boolean closing; // guarded by healthRegistration
    private volatile BooleanSupplier storageHealth; // null if no page storage is registered
    private final CopyOnWriteArrayList<RollbackReconciler> rollbackReconcilers = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<CommitReconciler> commitReconcilers = new CopyOnWriteArrayList<>();

    public TransactionManager(LogManager logManager, LockManager lockManager) {
        this(logManager, lockManager, 1L, null);
    }

    public TransactionManager(
            LogManager logManager,
            LockManager lockManager,
            long initialNextTxnId,
            UndoRecordHandler undoHandler
    ) {
        this.logManager = Objects.requireNonNull(logManager, "logManager must not be null");
        this.lockManager = Objects.requireNonNull(lockManager, "lockManager must not be null");
        if (initialNextTxnId < 1L) {
            throw new IllegalArgumentException("initialNextTxnId must be >= 1, got " + initialNextTxnId);
        }
        this.nextTxnId = new AtomicLong(initialNextTxnId);
        this.undoHandler = undoHandler;
    }

    /**
     * Registers the health of the page storage this manager's transactions change. Once it reports
     * unavailable, no commit succeeds and no rollback that needs page undo reports success.
     * Permitted once, and only before the first {@link #begin}.
     *
     * @throws IllegalStateException if health is already registered or a transaction has begun
     */
    void registerStorageHealth(BooleanSupplier available) {
        Objects.requireNonNull(available, "available must not be null");
        synchronized (healthRegistration) {
            if (storageHealth != null) {
                throw new IllegalStateException(
                        "Storage health is already registered; a TransactionManager takes one TxPageMutator");
            }
            if (transactionsStarted) {
                throw new IllegalStateException("Storage health must be registered before the first transaction");
            }
            storageHealth = available;
        }
    }

    private boolean isStorageAvailable() {
        BooleanSupplier health = storageHealth;
        return health == null || health.getAsBoolean();
    }

    private void requireStorage(String action, Transaction tx) {
        if (!isStorageAvailable()) {
            throw new TransactionException("Cannot " + action + " " + tx.getId() + ": page storage is unavailable");
        }
    }

    /**
     * Registers a callback invoked after WAL rollback completes and before Strict 2PL locks are
     * released on a full rollback.
     */
    public void addRollbackReconciler(RollbackReconciler reconciler) {
        rollbackReconcilers.add(Objects.requireNonNull(reconciler, "reconciler must not be null"));
    }

    /**
     * Removes a previously registered rollback reconciler.
     */
    public void removeRollbackReconciler(RollbackReconciler reconciler) {
        if (reconciler != null) {
            rollbackReconcilers.remove(reconciler);
        }
    }

    /**
     * Registers a callback invoked once after a durable {@code COMMIT} and before Strict 2PL
     * locks are released.
     */
    public void addCommitReconciler(CommitReconciler reconciler) {
        commitReconcilers.add(Objects.requireNonNull(reconciler, "reconciler must not be null"));
    }

    /**
     * Removes a previously registered commit reconciler.
     */
    public void removeCommitReconciler(CommitReconciler reconciler) {
        if (reconciler != null) {
            commitReconcilers.remove(reconciler);
        }
    }

    /**
     * Begins shutdown gating under {@code healthRegistration}, rejecting new {@link #begin} calls.
     *
     * @return {@code true} if the manager is already in fail-stop state
     * @throws IllegalStateException if healthy transactions are active or beginning
     */
    public boolean beginShutdown() {
        synchronized (healthRegistration) {
            if (closing) {
                return this.failStop;
            }
            if (!this.failStop && (pendingBegins > 0 || !activeTransactions.isEmpty())) {
                throw new IllegalStateException(
                        "Cannot shut down while active or starting transactions exist (pending="
                                + pendingBegins + ", active=" + activeTransactions.size() + ")"
                );
            }
            this.closing = true;
            return this.failStop;
        }
    }

    /** Reverts {@link #beginShutdown()} if a retryable close check failed while healthy. */
    public void cancelShutdown() {
        synchronized (healthRegistration) {
            if (!this.failStop) {
                this.closing = false;
            }
        }
    }

    /** Forces fail-stop + closing state for teardown after an unrecoverable error. */
    public void enterFailStopShutdown() {
        synchronized (healthRegistration) {
            this.failStop = true;
            this.closing = true;
        }
    }

    public boolean isClosing() {
        synchronized (healthRegistration) {
            return closing;
        }
    }

    public Transaction begin(boolean explicit) throws IOException {
        ensureOperational();
        if (currentSessionTx.get() != null) {
            throw new TransactionException("Nested transactions are not supported on the same thread");
        }
        synchronized (healthRegistration) {
            if (closing) {
                throw new IllegalStateException("TransactionManager is shutting down");
            }
            transactionsStarted = true;
            pendingBegins++;
        }

        try {
            checkpointBarrier.readLock().lock();
            try {
                ensureOperational();
                long rawId = allocateNextTxnId();
                TransactionId txnId = new TransactionId(rawId);
                long beginLsn;
                try {
                    beginLsn = logManager.appendBegin(rawId);
                } catch (IOException | RuntimeException | Error ex) {
                    if (logManager.isUnusable()) {
                        this.failStop = true;
                    }
                    throw ex;
                }
                Transaction tx = new Transaction(txnId, Thread.currentThread().threadId(), explicit, beginLsn);
                activeTransactions.put(rawId, tx);
                currentSessionTx.set(tx);
                return tx;
            } finally {
                checkpointBarrier.readLock().unlock();
            }
        } finally {
            synchronized (healthRegistration) {
                pendingBegins--;
            }
        }
    }

    public Optional<Transaction> currentTransaction() {
        return Optional.ofNullable(currentSessionTx.get());
    }

    public void beginDeferredStatementRollback() {
        deferredStatementRollbackDepth.set(deferredStatementRollbackDepth.get() + 1);
    }

    public void endDeferredStatementRollback() {
        int next = deferredStatementRollbackDepth.get() - 1;
        if (next <= 0) {
            deferredStatementRollbackDepth.remove();
        } else {
            deferredStatementRollbackDepth.set(next);
        }
    }

    public boolean isDeferredStatementRollback() {
        return deferredStatementRollbackDepth.get() > 0;
    }

    public Transaction requireActiveTransaction() {
        ensureOperational();
        Transaction tx = currentSessionTx.get();
        if (tx == null) {
            throw new TransactionException("No active transaction is bound to the current thread");
        }
        if (tx.getState() != TransactionState.ACTIVE) {
            throw new TransactionException("Bound transaction " + tx.getId() + " is not ACTIVE: " + tx.getState());
        }
        return tx;
    }

    public void acquireSharedLock(Transaction tx, LockResource resource) throws IOException {
        acquireLock(tx, resource, LockMode.SHARED);
    }

    public void acquireExclusiveLock(Transaction tx, LockResource resource) throws IOException {
        acquireLock(tx, resource, LockMode.EXCLUSIVE);
    }

    private void acquireLock(Transaction tx, LockResource resource, LockMode mode) throws IOException {
        Objects.requireNonNull(resource, "resource must not be null");
        requireOwnedActiveTransaction(tx);
        try {
            if (mode == LockMode.SHARED) {
                lockManager.lockShared(tx.getId(), resource);
            } else {
                lockManager.lockExclusive(tx.getId(), resource);
            }
        } catch (DeadlockException dlEx) {
            try {
                rollback(tx);
            } catch (IOException | RuntimeException | Error rollbackEx) {
                dlEx.addSuppressed(rollbackEx);
            }
            throw dlEx;
        }
    }

    public void commit(Transaction tx) throws IOException {
        requireOwnedActiveTransaction(tx);
        // Refused before any COMMIT record: the transaction stays ACTIVE with its locks.
        requireStorage("commit", tx);

        boolean releaseLocks = false;
        boolean runCaseARollback = false;
        IOException commitFailure = null;

        checkpointBarrier.readLock().lock();
        try {
            // Again: storage may have been lost while waiting for the barrier.
            requireStorage("commit", tx);

            long commitLsn;
            try {
                commitLsn = logManager.appendCommit(tx.getId().value(), tx.getLastLSN());
            } catch (IOException appendEx) {
                if (!logManager.isUnusable()) {
                    // Case A: Confirmed unpublished COMMIT (WAL truncated cleanly & usable).
                    commitFailure = appendEx;
                    runCaseARollback = true;
                    commitLsn = LogSequenceNumber.INVALID_LSN;
                } else {
                    markInDoubtAndFailStop(tx);
                    throw appendEx;
                }
            } catch (RuntimeException | Error ex) {
                markInDoubtAndFailStop(tx);
                throw ex;
            }

            if (commitFailure == null) {
                try {
                    logManager.flushTo(commitLsn);
                } catch (IOException | RuntimeException | Error flushEx) {
                    // Case B: COMMIT record published, durability uncertain.
                    markInDoubtAndFailStop(tx);
                    throw flushEx;
                }

                // Lost while committing: COMMIT may be durable, but pages cannot be written.
                if (!isStorageAvailable()) {
                    markInDoubtAndFailStop(tx);
                    throw new TransactionException("Outcome of " + tx.getId()
                            + " is unknown: page storage became unavailable during commit");
                }

                // COMMIT is durable: mark COMMITTED and detach from activeTransactions under barrier.
                tx.setState(TransactionState.COMMITTED);
                activeTransactions.remove(tx.getId().value());
                releaseLocks = true;
                currentSessionTx.remove();

                try {
                    logManager.appendTxEnd(tx.getId().value(), commitLsn);
                } catch (IOException txEndEx) {
                    if (logManager.isUnusable()) {
                        this.failStop = true;
                        throw txEndEx;
                    }
                    // Durable COMMIT already succeeded and WAL tail remains healthy.
                } catch (RuntimeException txEndEx) {
                    if (logManager.isUnusable()) {
                        this.failStop = true;
                        throw txEndEx;
                    }
                } catch (Error txEndError) {
                    if (logManager.isUnusable()) {
                        this.failStop = true;
                    }
                    throw txEndError;
                }
            }
        } finally {
            checkpointBarrier.readLock().unlock();
            if (releaseLocks) {
                if (!this.failStop) {
                    boolean callbackFailed = false;
                    try {
                        runCommitReconcilers(tx);
                    } catch (IOException | RuntimeException | Error ex) {
                        this.failStop = true;
                        callbackFailed = true;
                        throw ex;
                    } finally {
                        if (!callbackFailed) {
                            lockManager.unlockAll(tx.getId());
                        }
                    }
                } else {
                    lockManager.unlockAll(tx.getId());
                }
            }
        }

        if (runCaseARollback) {
            try {
                rollback(tx);
            } catch (IOException | RuntimeException | Error rollbackEx) {
                commitFailure.addSuppressed(rollbackEx);
            }
            throw commitFailure;
        }
    }

    public void rollback(Transaction tx) throws IOException {
        // A pending interrupt would close the file channels on the first I/O.
        boolean interrupted = Thread.interrupted();
        try {
            rollbackUninterrupted(tx);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void rollbackUninterrupted(Transaction tx) throws IOException {
        requireOwnedActiveTransaction(tx);

        boolean releaseLocks = false;
        checkpointBarrier.readLock().lock();
        try {
            PreflightSummary preflight = preflightFullRollback(tx);
            if (this.undoHandler == null && preflight.containsPhysicalMutation()) {
                enterIncompleteRollbackFailStop(tx);
                throw new IllegalStateException(
                        "Cannot rollback transaction " + tx.getId()
                                + " with physical page mutations: no UndoRecordHandler is configured"
                );
            }

            tx.setState(TransactionState.ROLLING_BACK);
            long abortLsn = logManager.appendAbort(tx.getId().value(), tx.getLastLSN());
            tx.setLastLSN(abortLsn);

            if (preflight.changedPages()) {
                requireStorage("roll back", tx); // ABORT is logged; no undo is attempted
            }
            executeUndoLoop(tx, abortLsn, true, LogSequenceNumber.INVALID_LSN);
            if (preflight.changedPages()) {
                requireStorage("roll back", tx);
            }

            logManager.appendTxEnd(tx.getId().value(), tx.getLastLSN());
            tx.setState(TransactionState.ABORTED);
            activeTransactions.remove(tx.getId().value());
            currentSessionTx.remove();
            releaseLocks = true;
        } catch (IOException | RuntimeException | Error ex) {
            enterIncompleteRollbackFailStop(tx);
            throw ex;
        } finally {
            checkpointBarrier.readLock().unlock();
        }

        if (releaseLocks) {
            try {
                runRollbackReconcilers(tx, true, tx.getBeginLSN());
            } catch (IOException | RuntimeException | Error ex) {
                enterIncompleteRollbackFailStop(tx);
                throw ex;
            } finally {
                if (!this.failStop) {
                    lockManager.unlockAll(tx.getId());
                }
            }
        }
    }

    public void rollbackTo(Transaction tx, long savepointLSN) throws IOException {
        // A pending interrupt would close the file channels on the first I/O.
        boolean interrupted = Thread.interrupted();
        try {
            rollbackToUninterrupted(tx, savepointLSN);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void rollbackToUninterrupted(Transaction tx, long savepointLSN) throws IOException {
        requireOwnedActiveTransaction(tx);
        if (!LogSequenceNumber.isValid(savepointLSN)
                || savepointLSN < tx.getBeginLSN()
                || savepointLSN > tx.getLastLSN()) {
            throw new TransactionException(
                    "Invalid savepoint LSN " + savepointLSN + " for transaction " + tx.getId()
                            + " (begin=" + tx.getBeginLSN() + ", last=" + tx.getLastLSN() + ")"
            );
        }

        boolean reconcileAfter = false;
        checkpointBarrier.readLock().lock();
        try {
            PreflightSummary preflight = preflightSavepointRollback(tx, savepointLSN);
            if (this.undoHandler == null && preflight.containsPhysicalMutation()) {
                enterIncompleteRollbackFailStop(tx);
                throw new IllegalStateException(
                        "Cannot rollbackTo savepoint " + savepointLSN + " for " + tx.getId()
                                + " with physical page mutations: no UndoRecordHandler is configured"
                );
            }

            if (preflight.changedPages()) {
                requireStorage("roll back to a savepoint in", tx);
            }
            long preUndoLastLsn = tx.getLastLSN();
            executeUndoLoop(tx, tx.getLastLSN(), false, savepointLSN);
            if (preflight.changedPages()) {
                requireStorage("roll back to a savepoint in", tx);
            }
            tx.retainSavepointsUpToLsn(savepointLSN);
            reconcileAfter = tx.getLastLSN() != preUndoLastLsn || preflight.changedPages();
        } catch (InvalidSavepointException ex) {
            // Caller supplied a non-ancestor savepoint: leave transaction ACTIVE, locks held, WAL untouched.
            throw new TransactionException(ex.getMessage(), ex);
        } catch (IOException | RuntimeException | Error ex) {
            enterIncompleteRollbackFailStop(tx);
            throw ex;
        } finally {
            checkpointBarrier.readLock().unlock();
        }

        if (reconcileAfter) {
            try {
                runRollbackReconcilers(tx, false, savepointLSN);
            } catch (IOException | RuntimeException | Error ex) {
                enterIncompleteRollbackFailStop(tx);
                throw ex;
            }
        }
    }

    private void runCommitReconcilers(Transaction tx) throws IOException {
        for (CommitReconciler reconciler : commitReconcilers) {
            reconciler.reconcileAfterCommit(tx);
        }
    }

    private void runRollbackReconcilers(Transaction tx, boolean fullRollback, long targetLSN) throws IOException {
        for (RollbackReconciler reconciler : rollbackReconcilers) {
            reconciler.reconcileAfterRollback(tx, fullRollback, targetLSN);
        }
    }

    /**
     * Appends a {@code PAGE_WRITE} record for an active transaction. If the append fails after
     * partial WAL bytes may have been written and WAL tail cleanup also fails
     * ({@code logManager.isUnusable()}), the append outcome is uncertain: the transaction
     * transitions to {@link TransactionState#IN_DOUBT}, the manager enters fail-stop, the
     * {@code ThreadLocal} session is cleared, and registration plus Strict 2PL locks are retained.
     */
    public long logPageWrite(Transaction tx, int pageId, int offset, byte[] beforeSlice, byte[] afterSlice)
            throws IOException {
        return appendTxWalRecord(tx, () -> logManager.appendPageWrite(
                tx.getId().value(), tx.getLastLSN(), pageId, offset, beforeSlice, afterSlice
        ));
    }

    /**
     * Appends a {@code PAGE_ALLOCATE} record for an active transaction. Uses the same
     * {@link TransactionState#IN_DOUBT} fail-stop policy as {@link #logPageWrite} when WAL
     * tail cleanup fails and the append outcome is uncertain.
     */
    public long logPageAllocate(Transaction tx, int newPageId, int prevPageCount) throws IOException {
        return appendTxWalRecord(tx, () -> logManager.appendPageAllocate(
                tx.getId().value(), tx.getLastLSN(), newPageId, prevPageCount
        ));
    }

    private long appendTxWalRecord(Transaction tx, LsnAppend appendOp) throws IOException {
        requireOwnedActiveTransaction(tx);
        checkpointBarrier.readLock().lock();
        try {
            requireOwnedActiveTransaction(tx);
            long lsn = appendOp.run();
            tx.setLastLSN(lsn);
            return lsn;
        } catch (IOException | RuntimeException | Error ex) {
            if (logManager.isUnusable()) {
                // WAL tail cleanup failed: append outcome is uncertain, so move tx out of ACTIVE.
                markInDoubtAndFailStop(tx);
            }
            throw ex;
        } finally {
            checkpointBarrier.readLock().unlock();
        }
    }

    /**
     * Fail-stops the manager when a logged page change could not be installed. The transaction
     * becomes {@link TransactionState#IN_DOUBT} and leaves this thread, while its registration and
     * Strict 2PL locks are retained. Call it before releasing the checkpoint barrier.
     *
     * <p>This does not require the manager or log to be operational.
     *
     * @throws TransactionException if this thread does not hold the checkpoint read barrier, or
     *                              {@code tx} is not its ACTIVE transaction; nothing changes
     */
    void failStopAfterLoggedMutation(Transaction tx) {
        Objects.requireNonNull(tx, "tx must not be null");
        if (checkpointBarrier.getReadHoldCount() == 0) {
            throw new TransactionException(
                    "Cannot fail-stop " + tx.getId() + " without holding the checkpoint read barrier");
        }
        if (currentSessionTx.get() != tx || tx.getState() != TransactionState.ACTIVE) {
            throw new TransactionException(
                    "Transaction " + tx.getId() + " is not the ACTIVE transaction of the current thread");
        }
        markInDoubtAndFailStop(tx);
    }

    public <T> T withCheckpointReadLock(WalOperation<T> operation) throws IOException {
        Objects.requireNonNull(operation, "operation must not be null");
        ensureOperational();
        checkpointBarrier.readLock().lock();
        try {
            ensureOperational();
            return operation.run();
        } finally {
            checkpointBarrier.readLock().unlock();
        }
    }

    public <T> T withCheckpointWriteLock(WalOperation<T> operation) throws IOException {
        Objects.requireNonNull(operation, "operation must not be null");
        ensureOperational();
        checkpointBarrier.writeLock().lock();
        try {
            ensureOperational();
            return operation.run();
        } finally {
            checkpointBarrier.writeLock().unlock();
        }
    }

    public List<LogRecord.ActiveTxnEntry> activeTransactionSnapshot() {
        List<LogRecord.ActiveTxnEntry> entries = new ArrayList<>(activeTransactions.size());
        for (Transaction tx : activeTransactions.values()) {
            TransactionState st = tx.getState();
            if (st == TransactionState.ACTIVE || st == TransactionState.ROLLING_BACK) {
                entries.add(new LogRecord.ActiveTxnEntry(tx.getId().value(), tx.getLastLSN()));
            }
        }
        entries.sort(Comparator.comparingLong(LogRecord.ActiveTxnEntry::txnId));
        return List.copyOf(entries);
    }

    public long minActiveBeginLSN() {
        long min = Long.MAX_VALUE;
        for (Transaction tx : activeTransactions.values()) {
            TransactionState st = tx.getState();
            if (st == TransactionState.ACTIVE || st == TransactionState.ROLLING_BACK) {
                min = Math.min(min, tx.getBeginLSN());
            }
        }
        return min;
    }

    public boolean isFailStop() {
        return failStop;
    }

    public boolean isTransactionRegistered(TransactionId txnId) {
        Objects.requireNonNull(txnId, "txnId must not be null");
        return activeTransactions.containsKey(txnId.value());
    }

    public int getRegisteredTransactionCount() {
        return activeTransactions.size();
    }

    public LockManager getLockManager() {
        return lockManager;
    }

    public LogManager getLogManager() {
        return logManager;
    }

    int getCheckpointBarrierReadHoldCount() {
        return checkpointBarrier.getReadHoldCount();
    }

    boolean hasQueuedCheckpointBarrierThreads() {
        return checkpointBarrier.hasQueuedThreads();
    }

    private PreflightSummary preflightFullRollback(Transaction tx) throws IOException {
        boolean hasPhysical = false;
        boolean hasCompensation = false;
        long cursor = tx.getLastLSN();
        while (true) {
            LogRecord rec = readOwnedRecord(tx, cursor);
            validateUndoChainRecord(tx, rec);
            if (rec.type() == LogRecordType.BEGIN) {
                return new PreflightSummary(hasPhysical, hasCompensation);
            }
            hasCompensation |= rec.type() == LogRecordType.CLR;
            if (rec.type() == LogRecordType.PAGE_WRITE || rec.type() == LogRecordType.PAGE_ALLOCATE) {
                hasPhysical = true;
            }
            long next = (rec.type() == LogRecordType.CLR) ? rec.undoNextLSN() : rec.prevLSN();
            if (!LogSequenceNumber.isValid(next) || next < tx.getBeginLSN() || next >= cursor) {
                throw new IllegalStateException(
                        "Corrupted or non-progressing undo chain at LSN " + cursor + " -> " + next + " for " + tx.getId()
                );
            }
            cursor = next;
        }
    }

    private PreflightSummary preflightSavepointRollback(Transaction tx, long savepointLSN) throws IOException {
        boolean hasPhysical = false;
        boolean hasCompensation = false;
        long cursor = tx.getLastLSN();
        LogRecord head = readOwnedRecord(tx, cursor);
        validateUndoChainRecord(tx, head);
        if (savepointLSN == cursor) {
            return new PreflightSummary(false, false);
        }

        while (true) {
            if (head.type() == LogRecordType.BEGIN) {
                throw new InvalidSavepointException(
                        "Savepoint LSN " + savepointLSN + " is not an ancestor in undo chain of " + tx.getId()
                );
            }
            hasCompensation |= head.type() == LogRecordType.CLR;
            if (head.type() == LogRecordType.PAGE_WRITE || head.type() == LogRecordType.PAGE_ALLOCATE) {
                hasPhysical = true;
            }
            long next = (head.type() == LogRecordType.CLR) ? head.undoNextLSN() : head.prevLSN();
            if (!LogSequenceNumber.isValid(next) || next < tx.getBeginLSN() || next >= cursor) {
                throw new IllegalStateException(
                        "Corrupted or non-progressing undo chain at LSN " + cursor + " -> " + next + " for " + tx.getId()
                );
            }
            if (next == savepointLSN) {
                LogRecord anchor = readOwnedRecord(tx, savepointLSN);
                validateUndoChainRecord(tx, anchor);
                return new PreflightSummary(hasPhysical, hasCompensation);
            }
            if (next < savepointLSN) {
                throw new InvalidSavepointException(
                        "Savepoint LSN " + savepointLSN + " is not an undo-chain ancestor of " + tx.getId()
                );
            }
            cursor = next;
            head = readOwnedRecord(tx, cursor);
            validateUndoChainRecord(tx, head);
        }
    }

    private static void validateUndoChainRecord(Transaction tx, LogRecord rec) {
        switch (rec.type()) {
            case BEGIN -> {
                if (rec.lsn() != tx.getBeginLSN() || rec.prevLSN() != LogSequenceNumber.INVALID_LSN) {
                    throw new IllegalStateException(
                            "Corrupted BEGIN termination at LSN " + rec.lsn() + " for " + tx.getId()
                    );
                }
            }
            case PAGE_WRITE, PAGE_ALLOCATE, CLR -> {
                // Allowed records before BEGIN in an ACTIVE transaction's undo chain.
            }
            default -> throw new IllegalStateException(
                    "Unexpected WAL record type " + rec.type() + " in undo chain at LSN "
                            + rec.lsn() + " for " + tx.getId()
            );
        }
    }

    private void executeUndoLoop(Transaction tx, long startLSN, boolean toBegin, long savepointLSN)
            throws IOException {
        long cursor = startLSN;
        while (toBegin || cursor > savepointLSN) {
            LogRecord rec = readOwnedRecord(tx, cursor);
            switch (rec.type()) {
                case BEGIN -> {
                    if (!toBegin) {
                        throw new IllegalStateException("Reached BEGIN unexpectedly before savepoint " + savepointLSN);
                    }
                    return;
                }
                case ABORT -> {
                    if (!toBegin || rec.lsn() != startLSN) {
                        throw new IllegalStateException(
                                "Unexpected ABORT record at LSN " + rec.lsn() + " in undo chain for " + tx.getId()
                        );
                    }
                    cursor = rec.prevLSN();
                }
                case CLR -> cursor = rec.undoNextLSN();
                case PAGE_WRITE, PAGE_ALLOCATE -> {
                    requireStorage("undo for", tx);
                    UndoRecordHandler handler = this.undoHandler;
                    if (handler == null) {
                        throw new IllegalStateException("Missing UndoRecordHandler for " + rec.type());
                    }
                    int[] publishCount = {0};
                    long[] capturedClrLsn = {LogSequenceNumber.INVALID_LSN};
                    ClrPublisher publisher = (targetTx, undone) -> {
                        if (targetTx != tx || undone != rec) {
                            throw new IllegalStateException("ClrPublisher called with mismatched tx or record");
                        }
                        if (publishCount[0] != 0) {
                            publishCount[0]++;
                            throw new IllegalStateException(
                                    "ClrPublisher invoked multiple times for record LSN " + rec.lsn()
                            );
                        }
                        publishCount[0] = 1;
                        long clrLsn = (undone.type() == LogRecordType.PAGE_WRITE)
                                ? logManager.appendClrPageWrite(
                                        tx.getId().value(), tx.getLastLSN(), undone.prevLSN(),
                                        undone.pageId(), undone.offset(), undone.beforeImage())
                                : logManager.appendClrPageAllocate(
                                        tx.getId().value(), tx.getLastLSN(), undone.prevLSN());
                        tx.setLastLSN(clrLsn);
                        capturedClrLsn[0] = clrLsn;
                        return clrLsn;
                    };
                    long returnedClrLsn = handler.undoRecord(tx, rec, publisher);
                    if (publishCount[0] != 1
                            || !LogSequenceNumber.isValid(capturedClrLsn[0])
                            || returnedClrLsn != capturedClrLsn[0]
                            || tx.getLastLSN() != capturedClrLsn[0]) {
                        throw new IllegalStateException(
                                "UndoRecordHandler must invoke ClrPublisher once and return published CLR LSN for record LSN "
                                        + rec.lsn()
                        );
                    }
                    cursor = rec.prevLSN();
                }
                default -> throw new IllegalStateException(
                        "Unexpected WAL record type " + rec.type() + " in undo chain at LSN " + rec.lsn()
                );
            }
        }
    }

    private LogRecord readOwnedRecord(Transaction tx, long lsn) throws IOException {
        LogRecord rec = logManager.readRecord(lsn);
        if (!LogSequenceNumber.isValid(rec.lsn()) || rec.lsn() != lsn) {
            throw new IllegalStateException("WAL record LSN mismatch: expected " + lsn + ", got " + rec.lsn());
        }
        if (rec.txnId() != tx.getId().value()) {
            throw new IllegalStateException(
                    "WAL record ownership mismatch at LSN " + lsn
                            + ": expected " + tx.getId().value() + ", got " + rec.txnId()
            );
        }
        return rec;
    }

    private long allocateNextTxnId() {
        long current = nextTxnId.getAndUpdate(v -> v == Long.MAX_VALUE ? Long.MAX_VALUE : v + 1L);
        if (current == Long.MAX_VALUE) {
            throw new IllegalStateException("TransactionId space exhausted");
        }
        return current;
    }

    private void ensureOperational() {
        if (failStop) {
            throw new IllegalStateException("TransactionManager is in an unusable fail-stop state");
        }
        if (logManager.isUnusable()) {
            this.failStop = true;
            throw new IllegalStateException("LogManager is in an unusable fail-stop state");
        }
    }

    private void requireOwnedActiveTransaction(Transaction tx) {
        ensureOperational();
        Objects.requireNonNull(tx, "tx must not be null");
        long callerThread = Thread.currentThread().threadId();
        if (tx.getOwnerThreadId() != callerThread) {
            throw new TransactionException(
                    "Transaction " + tx.getId() + " belongs to thread " + tx.getOwnerThreadId()
                            + ", cannot be accessed from thread " + callerThread
            );
        }
        if (currentSessionTx.get() != tx) {
            throw new TransactionException(
                    "Transaction " + tx.getId() + " is not the active session transaction on thread " + callerThread
            );
        }
        if (tx.getState() != TransactionState.ACTIVE) {
            throw new TransactionException("Transaction " + tx.getId() + " is not ACTIVE: " + tx.getState());
        }
    }

    private void markInDoubtAndFailStop(Transaction tx) {
        tx.setState(TransactionState.IN_DOUBT);
        this.failStop = true;
        currentSessionTx.remove();
    }

    private void enterIncompleteRollbackFailStop(Transaction tx) {
        tx.setState(TransactionState.ABORT_FAILED);
        this.failStop = true;
        currentSessionTx.remove();
    }
}
