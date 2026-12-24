package com.minidb.storage;

import com.minidb.common.Constants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class DiskManagerLockTest {

    private static final long TIMEOUT_SECONDS = 30;

    @TempDir
    Path tempDir;

    private final FaultyStorage faults = new FaultyStorage();

    private Path database() {
        return tempDir.resolve("locked.db");
    }

    // Child processes, synchronized through their standard streams

    private static String location(Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (URISyntaxException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static Process probe(String mode, Path database) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classPath = location(LockProbe.class) + File.pathSeparator + location(DiskManager.class);
        return new ProcessBuilder(java, "-cp", classPath, LockProbe.class.getName(), mode, database.toString())
                .redirectErrorStream(true)
                .start();
    }

    private static String line(BufferedReader reader) throws Exception {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return String.valueOf(reader.readLine());
            } catch (IOException ex) {
                return ex.toString();
            }
        }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /** What a separate process gets when it tries to open the database now. */
    private static String otherProcess(Path database) throws Exception {
        Process child = probe("try", database);
        try (BufferedReader out = child.inputReader()) {
            String result = line(out).split(" ")[0];
            assertTrue(child.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            return result;
        } finally {
            child.destroyForcibly();
        }
    }

    @Test
    void aSecondOpenInTheSameProcessIsRejectedWithoutDisturbingTheFirst() throws Exception {
        try (DiskManager first = new DiskManager(database())) {
            assertThrows(IOException.class, () -> faults.open(database()));
            assertTrue(faults.events.isEmpty(), "rejected before any channel was opened");

            assertEquals("REJECTED", otherProcess(database()));
            assertEquals(0, first.allocatePage());
        }
    }

    @Test
    void closeReleasesTheLockAndKeepsTheSidecar() throws Exception {
        DiskManager first = new DiskManager(database());
        first.close();

        assertTrue(Files.exists(tempDir.resolve("locked.db.lock")));
        assertEquals("OPENED", otherProcess(database()));
        try (DiskManager second = new DiskManager(database())) {
            first.close(); // a repeated close must not release the new owner
            assertThrows(IOException.class, () -> new DiskManager(database()));
            assertEquals("REJECTED", otherProcess(database()));
        }
    }

    @Test
    void aLockHeldByAnotherProcessRejectsTheOpenBeforeAnyRepair() throws Exception {
        Process holder = probe("hold", database());
        try (BufferedReader out = holder.inputReader()) {
            assertEquals("HELD", line(out));
            byte[] inFlight = new byte[Constants.PAGE_SIZE + 100];
            Files.write(database(), inFlight);

            assertThrows(IOException.class, () -> faults.open(database()));

            assertEquals(List.of("lockOpen", "tryLock", "lockClose"), faults.events);
            assertArrayEquals(inFlight, Files.readAllBytes(database()));

            holder.outputWriter().write("release\n");
            holder.outputWriter().flush();
            assertEquals("CLOSED", line(out));
            assertTrue(holder.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            holder.destroyForcibly();
        }
        try (DiskManager now = new DiskManager(database())) {
            assertEquals(1, now.getPageCount());
        }
    }

    @Test
    void aSidecarLockedOutsideTheRegistryIsReportedAsAnIoException() throws Exception {
        Files.createFile(database());
        Path sidecar = database().toRealPath().resolveSibling("locked.db.lock");
        try (FileChannel raw = FileChannel.open(sidecar, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            raw.lock();
            assertThrows(IOException.class, () -> new DiskManager(database()));
        }
        new DiskManager(database()).close();
    }

    @Test
    void otherSpellingsOfThePathShareTheLock() throws Exception {
        Files.createDirectories(tempDir.resolve("sub"));
        try (DiskManager first = new DiskManager(database())) {
            Path spelled = tempDir.resolve("sub").resolve("..").resolve(".").resolve("locked.db");
            assertThrows(IOException.class, () -> new DiskManager(spelled));
            assertEquals("REJECTED", otherProcess(spelled));
        }
    }

    @Test
    void aDifferentLetterCaseIsTheSameDatabaseOnWindows() throws Exception {
        assumeTrue(System.getProperty("os.name").startsWith("Windows"));
        try (DiskManager first = new DiskManager(database())) {
            Path upper = tempDir.resolve("LOCKED.DB");
            assertThrows(IOException.class, () -> new DiskManager(upper));
            assertEquals("REJECTED", otherProcess(upper));
        }
    }

    @Test
    void aSymbolicLinkSharesTheLock() throws Exception {
        Path link = tempDir.resolve("alias.db");
        Files.createFile(database());
        try {
            Files.createSymbolicLink(link, database());
        } catch (IOException | UnsupportedOperationException | SecurityException ex) {
            assumeTrue(false, "symbolic links cannot be created here");
        }
        try (DiskManager first = new DiskManager(database())) {
            assertThrows(IOException.class, () -> new DiskManager(link));
            assertEquals("REJECTED", otherProcess(link));
        }
    }

    @Test
    void theDatabaseFileCanBeReadWhileLocked() throws Exception {
        try (DiskManager first = new DiskManager(database())) {
            first.allocatePage();
            assertEquals(Constants.PAGE_SIZE, Files.readAllBytes(database()).length);
            assertEquals("REJECTED", otherProcess(database()));
        }
    }

    @Test
    void aLostDatabaseChannelKeepsTheLockUntilClose() throws Exception {
        DiskManager first = faults.open(database());
        first.allocatePage();
        faults.interruptOn = "read";
        try {
            assertThrows(ClosedByInterruptException.class, () -> first.readPage(0, new byte[Constants.PAGE_SIZE]));
        } finally {
            assertTrue(Thread.interrupted());
        }
        assertTrue(first.isClosed());
        assertThrows(IOException.class, () -> new DiskManager(database()));
        assertEquals("REJECTED", otherProcess(database()));

        first.close();
        assertEquals("OPENED", otherProcess(database()));
    }

    @ParameterizedTest
    @CsvSource({"lockOpen", "tryLock"})
    void aFailureWhileLockingLeavesNothingHeld(String operation) throws Exception {
        IOException thrown = new IOException("Simulated");
        faults.fail(operation, thrown);

        assertSame(thrown, assertThrows(IOException.class, () -> faults.open(database())));

        assertFalse(faults.events.contains("size"), "database channel not opened");
        new DiskManager(database()).close();
    }

    @Test
    void closeAttemptsEveryStepInOrderAndSuppressesLaterFailures() throws Exception {
        DiskManager disk = faults.open(database());
        IOException close = new IOException("database close");
        IOException release = new IOException("release");
        faults.fail("close", close);
        faults.fail("release", release);
        faults.events.clear();

        assertSame(close, assertThrows(IOException.class, disk::close));

        assertEquals(List.of("close", "release", "lockClose"), faults.events);
        assertArrayEquals(new Throwable[]{release}, close.getSuppressed());
        new DiskManager(database()).close(); // the sidecar closed, so the registry entry is gone
    }

    @Test
    void aFailedReleaseWithASuccessfulSidecarCloseFreesTheDatabase() throws Exception {
        DiskManager disk = faults.open(database());
        InternalError release = new InternalError("release");
        faults.fail("release", release);

        assertSame(release, assertThrows(InternalError.class, disk::close));

        assertEquals("OPENED", otherProcess(database()));
        new DiskManager(database()).close();
    }

    @Test
    void anUncertainSidecarCloseKeepsTheRegistryEntry() throws Exception {
        DiskManager disk = faults.open(database());
        IOException lockClose = new IOException("sidecar close");
        faults.fail("lockClose", lockClose);

        assertSame(lockClose, assertThrows(IOException.class, disk::close));

        IOException rejected = assertThrows(IOException.class, () -> new DiskManager(database()));
        assertTrue(rejected.getMessage().contains("already open"));
        disk.close();
        assertThrows(IOException.class, () -> new DiskManager(database()));
    }

    @Test
    void constructionCleanupFailuresAreSuppressedUnderTheOriginalInOrder() throws Exception {
        IOException original = new IOException("size");
        IOException close = new IOException("database close");
        IOException release = new IOException("release");
        IOException lockClose = new IOException("sidecar close");
        faults.fail("size", original);
        faults.fail("close", close);
        faults.fail("release", release);
        faults.fail("lockClose", lockClose);

        assertSame(original, assertThrows(IOException.class, () -> faults.open(database())));

        assertArrayEquals(new Throwable[]{close, release, lockClose}, original.getSuppressed());
        assertThrows(IOException.class, () -> new DiskManager(database()), "sidecar state uncertain");
    }
}
