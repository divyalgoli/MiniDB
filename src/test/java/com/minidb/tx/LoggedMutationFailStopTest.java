package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoggedMutationFailStopTest {

    private static final LockResource TABLE = LockResource.table(1);

    @TempDir
    Path tempDir;

    @Test
    void appendsAdvanceLastLsnToTheReturnedValue() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("lsn.wal"))) {
            TransactionManager manager = new TransactionManager(log, new LockManager());
            Transaction tx = manager.begin(true);

            long write = manager.logPageWrite(tx, 0, 0, new byte[]{0}, new byte[]{1});
            assertEquals(write, tx.getLastLSN());
            long allocate = manager.logPageAllocate(tx, 3, 3);
            assertEquals(allocate, tx.getLastLSN());
            assertEquals(write, log.readRecord(allocate).prevLSN());
        }
    }

    @Test
    void failStopKeepsRegistrationAndLocksAndUnbindsTheThread() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("stop.wal"))) {
            LockManager locks = new LockManager();
            TransactionManager manager = new TransactionManager(log, locks);
            Transaction tx = manager.begin(true);
            manager.acquireExclusiveLock(tx, TABLE);
            long lsn = manager.logPageWrite(tx, 0, 0, new byte[]{0}, new byte[]{1});

            manager.withCheckpointReadLock(() -> {
                manager.failStopAfterLoggedMutation(tx);
                return null;
            });

            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertEquals(lsn, tx.getLastLSN());
            assertTrue(manager.isFailStop());
            assertTrue(manager.isTransactionRegistered(tx.getId()));
            assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
            assertTrue(manager.currentTransaction().isEmpty());
            assertTrue(manager.activeTransactionSnapshot().isEmpty());
            assertFalse(log.isUnusable());
            assertThrows(IllegalStateException.class, () -> manager.begin(true));
            assertThrows(IllegalStateException.class, () -> manager.rollback(tx));
            assertThrows(IllegalStateException.class, () -> manager.withCheckpointWriteLock(() -> null));
        }
    }

    @Test
    void failStopIsRejectedFromAThreadThatDoesNotOwnTheTransaction() throws Exception {
        try (LogManager log = LogManager.open(tempDir.resolve("foreign.wal"))) {
            TransactionManager manager = new TransactionManager(log, new LockManager());
            Transaction tx = manager.begin(true);

            CompletableFuture<Void> other = CompletableFuture.runAsync(() -> {
                try {
                    failStopUnderBarrier(manager, tx);
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
            });

            ExecutionException ex =
                    assertThrows(ExecutionException.class, () -> other.get(10, TimeUnit.SECONDS));
            assertInstanceOf(TransactionException.class, ex.getCause());
            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertFalse(manager.isFailStop());
            manager.rollback(tx);
            assertThrows(TransactionException.class, () -> failStopUnderBarrier(manager, tx));
            assertFalse(manager.isFailStop());
        }
    }

    @Test
    void failStopWithoutTheCheckpointReadBarrierChangesNothing() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("barrier.wal"))) {
            LockManager locks = new LockManager();
            TransactionManager manager = new TransactionManager(log, locks);
            Transaction tx = manager.begin(true);
            manager.acquireExclusiveLock(tx, TABLE);
            long lastLsn = tx.getLastLSN();

            assertThrows(TransactionException.class, () -> manager.failStopAfterLoggedMutation(tx));
            // The write side of the barrier is not a read hold.
            assertThrows(TransactionException.class, () -> manager.withCheckpointWriteLock(() -> {
                manager.failStopAfterLoggedMutation(tx);
                return null;
            }));

            assertEquals(TransactionState.ACTIVE, tx.getState());
            assertEquals(lastLsn, tx.getLastLSN());
            assertFalse(manager.isFailStop());
            assertSame(tx, manager.currentTransaction().orElseThrow());
            assertTrue(manager.isTransactionRegistered(tx.getId()));
            assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
            manager.commit(tx);
        }
    }

    @Test
    void errorDuringTheBeginWriteFailStopsImmediately() throws IOException {
        FailingWalOps ops = new FailingWalOps();
        try (LogManager log = LogManager.open(tempDir.resolve("begin.wal"), ops)) {
            TransactionManager manager = new TransactionManager(log, new LockManager());
            InternalError failure = new InternalError("Simulated error during BEGIN write");
            ops.writeError = failure;

            assertSame(failure, assertThrows(InternalError.class, () -> manager.begin(true)));

            assertTrue(log.isUnusable());
            assertTrue(manager.isFailStop());
            assertEquals(0, manager.getRegisteredTransactionCount());
            assertTrue(manager.currentTransaction().isEmpty());
        }
    }

    @Test
    void errorDuringTheTxnEndWriteFailStopsButKeepsTheDurableCommit() throws IOException {
        FailingWalOps ops = new FailingWalOps();
        Path path = tempDir.resolve("txn_end.wal");
        long commitLsn;
        try (LogManager log = LogManager.open(path, ops)) {
            LockManager locks = new LockManager();
            TransactionManager manager = new TransactionManager(log, locks);
            Transaction tx = manager.begin(true);
            manager.acquireExclusiveLock(tx, TABLE);
            commitLsn = log.getNextLSN();
            InternalError failure = new InternalError("Simulated error during TXN_END write");
            // Armed only once COMMIT has been written and forced, so the next write is TXN_END.
            ops.errorAfterNextForce = failure;

            assertSame(failure, assertThrows(InternalError.class, () -> manager.commit(tx)));

            assertTrue(log.getFlushedLSN() > commitLsn);
            assertTrue(log.isUnusable());
            assertTrue(manager.isFailStop());
            assertEquals(TransactionState.COMMITTED, tx.getState());
            assertFalse(manager.isTransactionRegistered(tx.getId()));
            assertTrue(manager.currentTransaction().isEmpty());
            assertTrue(locks.getHeldResources(tx.getId()).isEmpty());
        }
        try (LogManager reopened = LogManager.open(path)) {
            LogRecord commit = reopened.readRecord(commitLsn);
            assertEquals(LogRecordType.COMMIT, commit.type());
            // Nothing follows COMMIT: no TXN_END and no undo records.
            assertEquals(commitLsn + commit.totalLength(), reopened.getNextLSN());
        }
    }

    private static void failStopUnderBarrier(TransactionManager manager, Transaction tx) throws IOException {
        manager.withCheckpointReadLock(() -> {
            manager.failStopAfterLoggedMutation(tx);
            return null;
        });
    }

    @Test
    void uncheckedWalWriteFailureDuringAnAppendLeavesTheTransactionInDoubt() throws IOException {
        FailingWalOps ops = new FailingWalOps();
        try (LogManager log = LogManager.open(tempDir.resolve("doubt.wal"), ops)) {
            LockManager locks = new LockManager();
            TransactionManager manager = new TransactionManager(log, locks);
            Transaction tx = manager.begin(true);
            manager.acquireExclusiveLock(tx, TABLE);
            long lastBefore = tx.getLastLSN();
            ops.failWrites = true;

            assertThrows(IllegalStateException.class,
                    () -> manager.logPageWrite(tx, 0, 0, new byte[]{0}, new byte[]{1}));

            assertEquals(TransactionState.IN_DOUBT, tx.getState());
            assertEquals(lastBefore, tx.getLastLSN());
            assertTrue(manager.isFailStop());
            assertTrue(manager.isTransactionRegistered(tx.getId()));
            assertEquals(LockMode.EXCLUSIVE, locks.getHeldMode(tx.getId(), TABLE).orElseThrow());
        }
    }

    private static final class FailingWalOps implements LogManager.WalFileOps {

        boolean failWrites;
        Error writeError;
        Error errorAfterNextForce;

        @Override
        public LogManager.WalChannel openChannel(Path path, boolean createNew) throws IOException {
            FileChannel fc = createNew
                    ? FileChannel.open(path, StandardOpenOption.CREATE_NEW,
                            StandardOpenOption.READ, StandardOpenOption.WRITE)
                    : FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            return new LogManager.WalChannel() {
                @Override
                public long size() throws IOException {
                    return fc.size();
                }

                @Override
                public int read(ByteBuffer dst, long position) throws IOException {
                    return fc.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    if (writeError != null) {
                        throw writeError;
                    }
                    if (failWrites) {
                        throw new IllegalStateException("Simulated unchecked write failure");
                    }
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    fc.force(metaData);
                    if (errorAfterNextForce != null) {
                        writeError = errorAfterNextForce;
                        errorAfterNextForce = null;
                    }
                }

                @Override
                public void close() throws IOException {
                    fc.close();
                }
            };
        }

        @Override
        public void atomicMove(Path source, Path target, boolean replaceExisting) throws IOException {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
        }

        @Override
        public void syncDirectory(Path directory) {
        }
    }
}
