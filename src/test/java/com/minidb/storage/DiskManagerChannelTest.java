package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DiskManagerChannelTest {

    private static final int PAGE = Constants.PAGE_SIZE;

    @TempDir
    Path tempDir;

    private final FaultyStorage faults = new FaultyStorage();

    private Path database() {
        return tempDir.resolve("channel.db");
    }

    private static byte[] filled(int length, int value) {
        byte[] data = new byte[length];
        Arrays.fill(data, (byte) value);
        return data;
    }

    private static Throwable failure(String kind) {
        return switch (kind) {
            case "io" -> new IOException("Simulated");
            case "runtime" -> new IllegalStateException("Simulated");
            case "error" -> new InternalError("Simulated");
            default -> throw new IllegalArgumentException(kind);
        };
    }

    private static void run(DiskManager disk, String operation) throws IOException {
        switch (operation) {
            case "allocate" -> disk.allocatePage();
            case "read" -> disk.readPage(0, new byte[PAGE]);
            case "write" -> disk.writePage(0, new byte[PAGE]);
            case "flush" -> disk.flush();
            default -> throw new IllegalArgumentException(operation);
        }
    }

    private static String channelCall(String operation) {
        return switch (operation) {
            case "allocate", "write" -> "write";
            case "read" -> "read";
            default -> "force";
        };
    }

    private void assertUnavailable(DiskManager disk) {
        assertTrue(disk.isClosed());
        faults.events.clear();
        for (String operation : List.of("allocate", "read", "write", "flush")) {
            assertThrows(IllegalStateException.class, () -> run(disk, operation));
        }
        assertTrue(faults.events.isEmpty(), "no I/O after the channel was lost: " + faults.events);
    }

    // Channel loss

    @ParameterizedTest
    @CsvSource({"allocate", "read", "write", "flush"})
    void aClosedChannelExceptionMakesTheManagerPermanentlyUnavailable(String operation) throws IOException {
        for (ClosedChannelException thrown : List.of(new ClosedChannelException(), new AsynchronousCloseException())) {
            DiskManager disk = faults.open(tempDir.resolve(operation + thrown.getClass().getSimpleName()));
            disk.allocatePage();
            faults.fail(channelCall(operation), thrown);

            assertSame(thrown, assertThrows(ClosedChannelException.class, () -> run(disk, operation)));

            assertEquals(1, disk.getPageCount());
            assertUnavailable(disk);
            assertDoesNotThrow(disk::close);
            assertDoesNotThrow(disk::close);
        }
    }

    @ParameterizedTest
    @CsvSource({"allocate", "read", "write", "flush"})
    void aRealInterruptDuringIoLosesTheChannel(String operation) throws IOException {
        DiskManager disk = faults.open(database());
        disk.allocatePage();
        faults.interruptOn = channelCall(operation);
        try {
            assertThrows(ClosedByInterruptException.class, () -> run(disk, operation));
        } finally {
            assertTrue(Thread.interrupted());
        }
        assertUnavailable(disk);
        disk.close();
    }

    @ParameterizedTest
    @CsvSource({"allocate", "read", "write", "flush"})
    void anOrdinaryIoExceptionLeavesTheManagerUsable(String operation) throws IOException {
        try (DiskManager disk = faults.open(database())) {
            disk.allocatePage();
            Throwable thrown = failure("io");
            faults.fail(channelCall(operation), thrown);

            assertSame(thrown, assertThrows(IOException.class, () -> run(disk, operation)));

            assertFalse(disk.isClosed());
            assertDoesNotThrow(() -> run(disk, operation));
        }
    }

    // Allocation

    @Test
    void aPartialAllocationPublishesNoIdAndCanBeRetriedInPlace() throws IOException {
        try (DiskManager disk = faults.open(database())) {
            assertEquals(0, disk.allocatePage());
            faults.shortWrite = 100;
            faults.fail("write", new IOException("Simulated"));

            assertThrows(IOException.class, disk::allocatePage);

            assertEquals(1, disk.getPageCount());
            assertEquals(PAGE + 100, Files.size(database()));
            assertEquals(1, disk.allocatePage());
            assertEquals(2, disk.getPageCount());
            assertEquals(2L * PAGE, Files.size(database()));
            byte[] data = filled(PAGE, 9);
            disk.readPage(1, data);
            assertArrayEquals(new byte[PAGE], data);
        }
    }

    @Test
    void anInterruptedAllocationIsRepairedOnReopenBeforeTheCandidateIdIsAllocated() throws IOException {
        DiskManager disk = faults.open(database());
        assertEquals(0, disk.allocatePage());
        faults.shortWrite = 100;
        faults.interruptOn = "write";
        try {
            assertThrows(ClosedByInterruptException.class, disk::allocatePage);
        } finally {
            assertTrue(Thread.interrupted());
        }
        assertEquals(1, disk.getPageCount());
        assertEquals(PAGE + 100, Files.size(database()));
        disk.close();

        try (DiskManager reopened = new DiskManager(database())) {
            assertEquals(1, reopened.getPageCount());
            assertEquals(PAGE, Files.size(database()));
            assertEquals(1, reopened.allocatePage());
        }
    }

    // Open and repair

    @Test
    void anAlignedFileIsOpenedWithoutRepair() throws IOException {
        Files.write(database(), filled(2 * PAGE, 3));
        try (DiskManager disk = faults.open(database())) {
            assertEquals(2, disk.getPageCount());
            assertFalse(faults.events.contains("truncate"));
            assertFalse(faults.events.contains("force"));
        }
        assertArrayEquals(filled(2 * PAGE, 3), Files.readAllBytes(database()));
    }

    @ParameterizedTest
    @CsvSource({"0,1", "0,4095", "2,1", "2,4095"})
    void anAllZeroIncompletePageIsTruncatedAndForced(int completePages, int tail) throws IOException {
        byte[] complete = filled(completePages * PAGE, 3);
        Files.write(database(), Arrays.copyOf(complete, complete.length + tail));

        try (DiskManager disk = faults.open(database())) {
            assertEquals(completePages, disk.getPageCount());
            assertTrue(faults.events.indexOf("truncate") < faults.events.indexOf("force"));
            assertEquals(1, faults.events.stream().filter("force"::equals).count());
        }
        assertArrayEquals(complete, Files.readAllBytes(database()));
    }

    @Test
    void aCompleteOrphanPageIsPreservedAndItsIdIsNotReused() throws IOException {
        Files.write(database(), new byte[2 * PAGE + 10]);
        try (DiskManager disk = new DiskManager(database())) {
            assertEquals(2, disk.getPageCount());
            assertEquals(2, disk.allocatePage());
        }
    }

    @ParameterizedTest
    @CsvSource({"0,0", "0,122", "1,0", "1,4094"})
    void anIncompletePageWithAnyNonZeroByteIsRejectedAndUnchanged(int completePages, int nonZeroAt)
            throws IOException {
        byte[] content = new byte[completePages * PAGE + (nonZeroAt == 4094 ? 4095 : 123)];
        content[completePages * PAGE + nonZeroAt] = 1;
        Files.write(database(), content);

        assertThrows(IOException.class, () -> faults.open(database()));

        assertFalse(faults.events.contains("truncate"));
        assertArrayEquals(content, Files.readAllBytes(database()));
        assertEquals(List.of("close", "release", "lockClose"), lastEvents(3));
    }

    @ParameterizedTest
    @CsvSource({
        "size,io", "read,io", "truncate,io", "truncate,runtime", "truncate,error",
        "force,io", "force,runtime", "force,error"
    })
    void aFailedOpenClosesEverythingAndPropagatesTheOriginal(String operation, String kind) throws IOException {
        Files.write(database(), new byte[PAGE + 5]);
        Throwable thrown = failure(kind);
        faults.fail(operation, thrown);

        assertSame(thrown, assertThrows(Throwable.class, () -> faults.open(database())));

        assertEquals(List.of("close", "release", "lockClose"), lastEvents(3));
        try (DiskManager reopened = new DiskManager(database())) {
            assertEquals(1, reopened.getPageCount());
        }
    }

    private List<String> lastEvents(int count) {
        return faults.events.subList(faults.events.size() - count, faults.events.size());
    }
}
