package com.minidb.tx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalForceFailureTest {

    @TempDir
    Path tempDir;

    @Test
    void failedFlushToIsFailStopAndIsNeverRetried() throws IOException {
        Ops ops = new Ops();
        LogManager log = LogManager.open(tempDir.resolve("flush.wal"), ops);
        long lsn = log.appendBegin(1L);
        long flushedBefore = log.getFlushedLSN();
        ops.failForce = new IOException("Simulated force failure");

        assertThrows(IOException.class, () -> log.flushTo(lsn));
        assertTrue(log.isUnusable());
        assertEquals(flushedBefore, log.getFlushedLSN());

        ops.failForce = null;
        ops.events.clear();
        assertThrows(IllegalStateException.class, () -> log.flushTo(lsn));
        assertThrows(IllegalStateException.class, () -> log.appendBegin(2L));
        log.close();
        assertEquals(List.of("close"), ops.events);
    }

    @Test
    void uncheckedForceFailureIsAlsoFailStop() throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("unchecked.wal"), ops)) {
            long lsn = log.appendBegin(1L);
            ops.failForce = new IllegalStateException("Simulated unchecked failure");
            assertThrows(IllegalStateException.class, () -> log.flushTo(lsn));
            assertTrue(log.isUnusable());
        }
    }

    @Test
    void failedHeaderForceIsFailStopAndDoesNotActivateTheHeader() throws IOException {
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(tempDir.resolve("header.wal"), ops)) {
            long generation = log.getHeaderGeneration();
            int slot = log.getActiveHeaderSlot();
            ops.failForce = new IOException("Simulated force failure");

            assertThrows(IOException.class, () -> log.updateHeader(LogSequenceNumber.INITIAL_LSN, 0L));

            assertTrue(log.isUnusable());
            assertEquals(generation, log.getHeaderGeneration());
            assertEquals(slot, log.getActiveHeaderSlot());
        }
    }

    @Test
    void failedForceOnCloseReleasesTheChannelThenThrows() throws IOException {
        Ops ops = new Ops();
        LogManager log = LogManager.open(tempDir.resolve("close.wal"), ops);
        log.appendBegin(1L);
        ops.failForce = new IOException("Simulated force failure");
        ops.events.clear();

        assertThrows(IOException.class, log::close);

        assertEquals(List.of("force", "close"), ops.events);
        assertTrue(log.isUnusable());
        assertTrue(log.isClosed());
        log.close(); // no-op
        assertEquals(List.of("force", "close"), ops.events);
    }

    @Test
    void reopenForcesTheLogBeforeReportingRecordsAsFlushed() throws IOException {
        Path path = tempDir.resolve("reopen.wal");
        try (LogManager log = LogManager.open(path)) {
            log.appendBegin(1L);
        }
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(path, ops)) {
            assertEquals(List.of("force"), ops.events);
            assertEquals(log.getNextLSN(), log.getFlushedLSN());
        }
    }

    @Test
    void reopenForcesAfterRepairingATornTail() throws IOException {
        Path path = tempDir.resolve("torn.wal");
        try (LogManager log = LogManager.open(path)) {
            log.appendBegin(1L);
        }
        Files.write(path, new byte[]{48, 0}, StandardOpenOption.APPEND);
        Ops ops = new Ops();
        try (LogManager log = LogManager.open(path, ops)) {
            assertEquals(List.of("truncate", "force"), ops.events);
            assertEquals(log.getNextLSN(), log.getFlushedLSN());
        }
    }

    @Test
    void openFailsAndReleasesTheChannelWhenTheForceFails() throws IOException {
        Path path = tempDir.resolve("open.wal");
        try (LogManager log = LogManager.open(path)) {
            log.appendBegin(1L);
        }
        Ops ops = new Ops();
        ops.failForce = new IOException("Simulated force failure");

        assertThrows(IOException.class, () -> LogManager.open(path, ops));

        assertEquals(List.of("force", "close"), ops.events);
        try (LogManager log = LogManager.open(path)) {
            assertFalse(log.isUnusable());
        }
    }

    private static final class Ops implements LogManager.WalFileOps {

        final List<String> events = new ArrayList<>();
        Exception failForce;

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
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    events.add("truncate");
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    events.add("force");
                    if (failForce instanceof IOException io) {
                        throw io;
                    }
                    if (failForce instanceof RuntimeException rt) {
                        throw rt;
                    }
                    fc.force(metaData);
                }

                @Override
                public void close() throws IOException {
                    events.add("close");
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
