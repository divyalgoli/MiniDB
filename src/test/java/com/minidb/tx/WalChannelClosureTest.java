package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalChannelClosureTest {

    @TempDir
    Path tempDir;

    private final Ops ops = new Ops();

    private interface Operation {
        void run(LogManager log, long lsn) throws IOException;
    }

    private static Operation operation(String name) {
        return switch (name) {
            case "readHeader", "readPayload" -> (log, lsn) -> log.readRecord(lsn);
            case "scan" -> (log, lsn) -> log.readRecordsFrom(lsn);
            case "append" -> (log, lsn) -> log.appendBegin(2L);
            case "updateHeader" -> (log, lsn) -> log.updateHeader(LogSequenceNumber.INITIAL_LSN, 0L);
            default -> throw new IllegalArgumentException(name);
        };
    }

    private void arm(String name, ClosedChannelException failure, boolean interrupt) {
        if (name.equals("append") || name.equals("updateHeader")) {
            ops.writeFailure = failure;
            ops.interruptWrite = interrupt;
        } else {
            ops.readFailure = failure;
            ops.interruptRead = interrupt;
            ops.readsToSkip = name.equals("readPayload") ? 1 : 0;
        }
    }

    private static void assertRejected(LogManager log, long lsn) {
        assertTrue(log.isUnusable());
        assertThrows(IllegalStateException.class, () -> log.readRecord(lsn));
        assertThrows(IllegalStateException.class, () -> log.appendBegin(3L));
        assertThrows(IllegalStateException.class, () -> log.flushTo(lsn));
        assertDoesNotThrow(log::close);
    }

    @ParameterizedTest
    @CsvSource({"readHeader", "readPayload", "scan", "append", "updateHeader"})
    void aClosedChannelExceptionMakesTheLogUnusableAndIsPreserved(String name) throws IOException {
        for (ClosedChannelException thrown : new ClosedChannelException[]{
                new ClosedChannelException(), new AsynchronousCloseException()}) {
            LogManager log = LogManager.open(tempDir.resolve(name + thrown.getClass().getSimpleName()), ops);
            long lsn = log.appendBegin(1L);
            arm(name, thrown, false);

            assertSame(thrown,
                    assertThrows(ClosedChannelException.class, () -> operation(name).run(log, lsn)));

            assertRejected(log, lsn);
        }
    }

    @ParameterizedTest
    @CsvSource({"readHeader", "readPayload", "scan", "append", "updateHeader"})
    void aRealInterruptDuringIoMakesTheLogUnusable(String name) throws IOException {
        LogManager log = LogManager.open(tempDir.resolve("interrupt.wal"), ops);
        long lsn = log.appendBegin(1L);
        arm(name, null, true);
        try {
            assertThrows(ClosedByInterruptException.class, () -> operation(name).run(log, lsn));
        } finally {
            assertTrue(Thread.interrupted());
        }
        assertRejected(log, lsn);
    }

    @Test
    void ordinaryReadFailuresAndValidationErrorsLeaveTheLogUsable() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("usable.wal"), ops)) {
            long lsn = log.appendBegin(1L);
            ops.readFailure = new IOException("Simulated");
            assertThrows(IOException.class, () -> log.readRecord(lsn));
            assertThrows(IllegalArgumentException.class, () -> log.readRecord(lsn + 100_000));

            assertFalse(log.isUnusable());
            assertDoesNotThrow(() -> log.readRecord(lsn));
            assertDoesNotThrow(() -> log.appendBegin(2L));
        }
    }

    private static final class Ops implements LogManager.WalFileOps {

        IOException readFailure;
        IOException writeFailure;
        boolean interruptRead;
        boolean interruptWrite;
        int readsToSkip;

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
                    if (readsToSkip > 0) {
                        readsToSkip--;
                        return fc.read(dst, position);
                    }
                    if (interruptRead) {
                        interruptRead = false;
                        Thread.currentThread().interrupt();
                    }
                    IOException failure = readFailure;
                    readFailure = null;
                    if (failure != null) {
                        throw failure;
                    }
                    return fc.read(dst, position);
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    if (interruptWrite) {
                        interruptWrite = false;
                        Thread.currentThread().interrupt();
                    }
                    IOException failure = writeFailure;
                    writeFailure = null;
                    if (failure != null) {
                        throw failure;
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
