package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalUncheckedWriteFailureTest {

    @TempDir
    Path tempDir;

    private static Throwable failure(String kind) {
        return switch (kind) {
            case "runtime" -> new IllegalStateException("Simulated unchecked failure");
            case "error" -> new InternalError("Simulated error");
            case "io" -> new IOException("Simulated I/O failure");
            default -> throw new IllegalArgumentException(kind);
        };
    }

    /** logLock must be free: another thread has to reach the unusable check, not block. */
    private static void assertLockReleased(LogManager log) {
        CompletableFuture<Long> other = CompletableFuture.supplyAsync(() -> {
            try {
                return log.appendBegin(99L);
            } catch (IOException ex) {
                throw new java.io.UncheckedIOException(ex);
            }
        });
        ExecutionException ex = assertThrows(ExecutionException.class, () -> other.get(10, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, ex.getCause());
    }

    @ParameterizedTest
    @CsvSource({"runtime,0", "error,0", "runtime,10", "error,10"})
    void uncheckedAppendWriteFailureIsFailStop(String kind, int bytesFirst) throws IOException {
        Path path = tempDir.resolve("append.wal");
        Ops ops = new Ops();
        long nextBefore;
        try (LogManager log = LogManager.open(path, ops)) {
            log.appendBegin(1L);
            nextBefore = log.getNextLSN();
            long sizeBefore = Files.size(path);
            Throwable thrown = failure(kind);
            ops.failWrite(thrown, bytesFirst);

            assertSame(thrown, assertThrows(Throwable.class, () -> log.appendBegin(2L)));

            assertTrue(log.isUnusable());
            assertEquals(nextBefore, log.getNextLSN());
            assertEquals(sizeBefore + bytesFirst, Files.size(path));
            assertEquals(0, ops.truncates);
            assertEquals(0, ops.forces);
            assertLockReleased(log);
        }
        try (LogManager reopened = LogManager.open(path)) {
            assertEquals(nextBefore, reopened.getNextLSN());
        }
    }

    @ParameterizedTest
    @CsvSource({"runtime,0", "error,0", "runtime,10", "error,10"})
    void uncheckedHeaderWriteFailureIsFailStop(String kind, int bytesFirst) throws IOException {
        Path path = tempDir.resolve("header.wal");
        Ops ops = new Ops();
        long generation;
        try (LogManager log = LogManager.open(path, ops)) {
            generation = log.getHeaderGeneration();
            int slot = log.getActiveHeaderSlot();
            Throwable thrown = failure(kind);
            ops.failWrite(thrown, bytesFirst);

            assertSame(thrown, assertThrows(Throwable.class,
                    () -> log.updateHeader(LogSequenceNumber.INITIAL_LSN, 0L)));

            assertTrue(log.isUnusable());
            assertEquals(generation, log.getHeaderGeneration());
            assertEquals(slot, log.getActiveHeaderSlot());
            assertEquals(0, ops.forces);
            assertLockReleased(log);
        }
        try (LogManager reopened = LogManager.open(path)) {
            assertEquals(generation, reopened.getHeaderGeneration());
        }
    }

    @Test
    void appendIoFailureWithSuccessfulCleanupStaysUsable() throws IOException {
        Path path = tempDir.resolve("clean.wal");
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(path, ops)) {
            long sizeBefore = Files.size(path);
            Throwable thrown = failure("io");
            ops.failWrite(thrown, 10);

            assertSame(thrown, assertThrows(IOException.class, () -> log.appendBegin(1L)));

            assertFalse(log.isUnusable());
            assertEquals(sizeBefore, Files.size(path));
            assertEquals(0, thrown.getSuppressed().length);
            long lsn = log.appendBegin(2L);
            assertEquals(2L, log.readRecord(lsn).txnId());
        }
    }

    @ParameterizedTest
    @CsvSource({"truncate,io", "truncate,runtime", "force,io", "force,runtime"})
    void failedCleanupKeepsTheWriteExceptionAndIsFailStop(String step, String kind) throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("cleanup.wal"), ops)) {
            Throwable writeFailure = failure("io");
            Throwable cleanupFailure = failure(kind);
            ops.failWrite(writeFailure, 10);
            ops.failCleanup(step, cleanupFailure);

            assertSame(writeFailure, assertThrows(Throwable.class, () -> log.appendBegin(1L)));

            assertArrayEquals(new Throwable[]{cleanupFailure}, writeFailure.getSuppressed());
            assertTrue(log.isUnusable());
            assertLockReleased(log);
        }
    }

    @ParameterizedTest
    @CsvSource({"truncate", "force"})
    void errorDuringCleanupPropagatesWithTheWriteExceptionSuppressed(String step) throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("cleanup_error.wal"), ops)) {
            Throwable writeFailure = failure("io");
            Throwable cleanupError = failure("error");
            ops.failWrite(writeFailure, 10);
            ops.failCleanup(step, cleanupError);

            assertSame(cleanupError, assertThrows(Throwable.class, () -> log.appendBegin(1L)));

            assertArrayEquals(new Throwable[]{writeFailure}, cleanupError.getSuppressed());
            assertTrue(log.isUnusable());
            assertLockReleased(log);
        }
    }

    @Test
    void headerWriteIoFailureKeepsTheExistingBehaviour() throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("header_io.wal"), ops)) {
            long generation = log.getHeaderGeneration();
            ops.failWrite(failure("io"), 10);

            assertThrows(IOException.class, () -> log.updateHeader(LogSequenceNumber.INITIAL_LSN, 0L));

            assertFalse(log.isUnusable());
            assertEquals(generation, log.getHeaderGeneration());
            log.updateHeader(LogSequenceNumber.INITIAL_LSN, 0L);
            assertEquals(generation + 1, log.getHeaderGeneration());
        }
    }

    @Test
    void validationFailuresBeforeChannelIoLeaveTheLogUsable() throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("validation.wal"), ops)) {
            long begin = log.appendBegin(1L);
            int writes = ops.writes;

            assertThrows(IllegalArgumentException.class,
                    () -> log.appendPageWrite(1L, begin, 0, -1, new byte[1], new byte[1]));
            assertThrows(NullPointerException.class,
                    () -> log.appendPageWrite(1L, begin, 0, 0, null, new byte[1]));
            assertThrows(IllegalArgumentException.class, () -> log.updateHeader(-1L, 0L));

            assertEquals(writes, ops.writes);
            assertFalse(log.isUnusable());
            log.appendCommit(1L, begin);
        }
    }

    /** File-backed operations with injectable write, truncate and force failures. */
    private static final class Ops implements LogManager.WalFileOps {

        int writes;
        int truncates;
        int forces;
        private Throwable writeFailure;
        private int bytesBeforeWriteFailure;
        private String cleanupStep;
        private Throwable cleanupFailure;

        /** The next write stores {@code bytesFirst} bytes (as a short write), then fails. */
        void failWrite(Throwable failure, int bytesFirst) {
            writeFailure = failure;
            bytesBeforeWriteFailure = bytesFirst;
            truncates = 0;
            forces = 0;
        }

        void failCleanup(String step, Throwable failure) {
            cleanupStep = step;
            cleanupFailure = failure;
        }

        private static void raise(Throwable failure) throws IOException {
            if (failure instanceof IOException io) {
                throw io;
            }
            if (failure instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw (Error) failure;
        }

        private void cleanup(String step) throws IOException {
            if (step.equals(cleanupStep)) {
                cleanupStep = null;
                raise(cleanupFailure);
            }
        }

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
                    writes++;
                    if (writeFailure != null) {
                        if (bytesBeforeWriteFailure > 0) {
                            ByteBuffer part = src.slice(src.position(), bytesBeforeWriteFailure);
                            bytesBeforeWriteFailure = 0;
                            int written = fc.write(part, position);
                            src.position(src.position() + written);
                            return written;
                        }
                        Throwable failure = writeFailure;
                        writeFailure = null;
                        raise(failure);
                    }
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    truncates++;
                    cleanup("truncate");
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    forces++;
                    cleanup("force");
                    fc.force(metaData);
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
