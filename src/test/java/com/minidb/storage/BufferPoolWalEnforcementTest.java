package com.minidb.storage;

import com.minidb.common.Constants;
import com.minidb.tx.LogManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BufferPoolWalEnforcementTest {

    private static final long LSN = 9000L;

    @TempDir
    Path tempDir;

    private final List<String> events = new ArrayList<>();
    private DiskManager dm;
    private Store store;
    private Wal wal;

    @BeforeEach
    void setUp() throws IOException {
        dm = new DiskManager(tempDir.resolve("wal_pool.db"));
        store = new Store();
        wal = new Wal();
    }

    @AfterEach
    void tearDown() throws IOException {
        dm.close();
    }

    /** Every way a dirty page can reach the database file. */
    enum FlushPath { FETCH_EVICTION, NEW_PAGE_EVICTION, FLUSH_PAGE, FLUSH_ALL, CLOSE }

    private static void trigger(FlushPath path, BufferPoolManager bpm, int dirtyId, int otherId) throws IOException {
        switch (path) {
            case FETCH_EVICTION -> bpm.fetchPage(otherId);
            case NEW_PAGE_EVICTION -> bpm.newPage();
            case FLUSH_PAGE -> bpm.flushPage(dirtyId);
            case FLUSH_ALL -> bpm.flushAllPages();
            case CLOSE -> bpm.close();
        }
    }

    /** Leaves a one-frame pool holding one dirty, unpinned page. Page 0 exists only on disk. */
    private int dirtyPage(BufferPoolManager bpm, long lsn) throws IOException {
        dm.allocatePage();
        Page page = bpm.newPage();
        int id = page.getPageId();
        modify(page, (byte) 0x5A, lsn);
        assertTrue(bpm.unpinPage(id, false));
        events.clear();
        return id;
    }

    private static void modify(Page page, byte marker, long lsn) {
        page.lockWrite();
        try {
            page.getData()[0] = marker;
            page.markDirty();
            if (lsn != Constants.INVALID_LSN) {
                page.setPageLSN(lsn);
            }
        } finally {
            page.unlockWrite();
        }
    }

    private byte onDisk(int pageId) throws IOException {
        byte[] data = new byte[Constants.PAGE_SIZE];
        dm.readPage(pageId, data);
        return data[0];
    }

    /** The dirty page must still be cached, unchanged, unpinned and dirty. */
    private static void assertStillDirty(BufferPoolManager bpm, int id, long lsn) throws IOException {
        Page page = bpm.fetchPage(id);
        assertTrue(page.isDirty());
        assertEquals(lsn, page.getPageLSN());
        assertEquals(1, page.getPinCount());
        assertEquals((byte) 0x5A, page.getData()[0]);
        assertTrue(bpm.unpinPage(id, false));
    }

    @Test
    void pageLsnRequiresWriteLatchAndOnlyMovesForward() {
        Page page = new Page();
        assertEquals(Constants.INVALID_LSN, page.getPageLSN());
        assertThrows(IllegalStateException.class, () -> page.setPageLSN(LSN));
        page.lockRead();
        assertThrows(IllegalStateException.class, () -> page.setPageLSN(LSN));
        page.unlockRead();

        page.lockWrite();
        try {
            assertThrows(IllegalArgumentException.class, () -> page.setPageLSN(Constants.INVALID_LSN));
            assertThrows(IllegalArgumentException.class, () -> page.setPageLSN(-1L));
            page.setPageLSN(LSN);
            page.setPageLSN(LSN - 1);
            assertEquals(LSN, page.getPageLSN());
            page.setPageLSN(LSN + 1);
            assertEquals(LSN + 1, page.getPageLSN());
        } finally {
            page.unlockWrite();
        }
    }

    @Test
    void pageLsnIsClearedWhenAFrameIsReusedOrReloaded() throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int first = dirtyPage(bpm, LSN);

        Page reused = bpm.newPage(); // eviction, then Page.reset()
        assertEquals(Constants.INVALID_LSN, reused.getPageLSN());
        int second = reused.getPageId();
        modify(reused, (byte) 1, LSN + 100);
        assertTrue(bpm.unpinPage(second, false));

        Page reloaded = bpm.fetchPage(first); // fetchPage reuses the frame without reset()
        assertEquals(Constants.INVALID_LSN, reloaded.getPageLSN());
        modify(reloaded, (byte) 2, LSN + 200);
        assertTrue(bpm.unpinPage(first, false));

        assertTrue(bpm.deletePage(first));
        Page afterDelete = bpm.newPage();
        assertEquals(Constants.INVALID_LSN, afterDelete.getPageLSN());
    }

    @ParameterizedTest
    @EnumSource(FlushPath.class)
    void logIsForcedBeforeThePageIsWritten(FlushPath path) throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, LSN);

        trigger(path, bpm, id, 0);

        assertEquals(List.of("wal:" + LSN, "write:" + id), events.subList(0, 2));
        assertEquals((byte) 0x5A, onDisk(id));
    }

    @ParameterizedTest
    @EnumSource(FlushPath.class)
    void failedLogForceBlocksTheWriteAndKeepsThePage(FlushPath path) throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, LSN);
        int pages = dm.getPageCount();
        wal.fail = true;

        assertThrows(IOException.class, () -> trigger(path, bpm, id, 0));

        assertEquals(List.of("wal:" + LSN), events);
        assertEquals(0, onDisk(id));
        assertEquals(pages, dm.getPageCount());
        assertFalse(bpm.isClosed());
        assertStillDirty(bpm, id, LSN);

        wal.fail = false;
        bpm.flushAllPages();
        assertEquals((byte) 0x5A, onDisk(id));
    }

    @ParameterizedTest
    @EnumSource(FlushPath.class)
    void unusableLogBlocksTheWrite(FlushPath path) throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, LSN);
        wal.unusable = true;

        assertThrows(IOException.class, () -> trigger(path, bpm, id, 0));

        assertTrue(events.isEmpty());
        assertStillDirty(bpm, id, LSN);
    }

    @ParameterizedTest
    @EnumSource(FlushPath.class)
    void failedPageWriteKeepsThePageDirtyAndCached(FlushPath path) throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, LSN);
        int pages = dm.getPageCount();
        store.failWrite = true;

        assertThrows(IOException.class, () -> trigger(path, bpm, id, 0));

        assertEquals(pages, dm.getPageCount());
        assertStillDirty(bpm, id, LSN);

        store.failWrite = false;
        bpm.flushAllPages();
        assertEquals((byte) 0x5A, onDisk(id));
    }

    @ParameterizedTest
    @EnumSource(FlushPath.class)
    void strictModeRefusesADirtyPageWithoutAnLsn(FlushPath path) throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, Constants.INVALID_LSN);
        int pages = dm.getPageCount();

        assertThrows(IllegalStateException.class, () -> trigger(path, bpm, id, 0));

        assertTrue(events.isEmpty());
        assertEquals(pages, dm.getPageCount());
        assertStillDirty(bpm, id, Constants.INVALID_LSN);
    }

    @Test
    void strictModeAlsoRefusesPagesDirtiedOnlyThroughUnpin() throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = bpm.newPage().getPageId();
        assertTrue(bpm.unpinPage(id, true));
        assertThrows(IllegalStateException.class, () -> bpm.flushPage(id));
    }

    /** Database-file force failure is deliberately not fail-stop in Stage 3A. */
    @Test
    void failedDatabaseForceLeavesThePoolUsableAndRetryable() throws IOException {
        BufferPoolManager bpm = new BufferPoolManager(1, store, wal);
        int id = dirtyPage(bpm, LSN);
        store.failForce = true;

        assertThrows(IOException.class, () -> bpm.flushPage(id));
        assertThrows(IOException.class, bpm::close);
        assertFalse(bpm.isClosed());
        // The write itself succeeded, so the frame is already clean: a retry only forces.
        assertEquals(1, events.stream().filter(("write:" + id)::equals).count());

        store.failForce = false;
        bpm.close();
        assertTrue(bpm.isClosed());
    }

    @Test
    void bootstrapRequiresAnEmptyDatabaseAndAWal() throws IOException {
        assertThrows(NullPointerException.class, () -> BufferPoolManager.forBootstrap(1, dm, null));
        assertThrows(NullPointerException.class, () -> new BufferPoolManager(1, dm, null));
        dm.allocatePage();
        assertThrows(IllegalStateException.class, () -> BufferPoolManager.forBootstrap(1, dm, wal));
    }

    @Test
    void bootstrapWritesUnloggedPagesButStillHonoursTheWalRule() throws IOException {
        BufferPoolManager bpm = BufferPoolManager.forBootstrap(1, dm, wal);
        assertTrue(bpm.isBootstrapping());

        Page unlogged = bpm.newPage();
        int first = unlogged.getPageId();
        modify(unlogged, (byte) 1, Constants.INVALID_LSN);
        assertTrue(bpm.unpinPage(first, false));

        Page logged = bpm.newPage(); // evicts the unlogged page
        assertEquals((byte) 1, onDisk(first));
        assertTrue(events.isEmpty());

        int second = logged.getPageId();
        modify(logged, (byte) 2, LSN);
        assertTrue(bpm.unpinPage(second, false));
        wal.fail = true;
        assertThrows(IOException.class, bpm::completeBootstrap);
        assertTrue(bpm.isBootstrapping());
        assertEquals(0, onDisk(second));
    }

    @Test
    void completingBootstrapFlushesEverythingAndIsIrreversible() throws IOException {
        BufferPoolManager bpm = BufferPoolManager.forBootstrap(2, store, wal, 0);
        Page page = bpm.newPage();
        int id = page.getPageId();
        modify(page, (byte) 7, Constants.INVALID_LSN);

        assertThrows(IllegalStateException.class, bpm::completeBootstrap); // still pinned
        assertTrue(bpm.isBootstrapping());
        assertTrue(bpm.unpinPage(id, false));

        store.failWrite = true;
        assertThrows(IOException.class, bpm::completeBootstrap);
        assertTrue(bpm.isBootstrapping());

        store.failWrite = false;
        store.failForce = true;
        assertThrows(IOException.class, bpm::completeBootstrap);
        assertTrue(bpm.isBootstrapping());

        store.failForce = false;
        bpm.completeBootstrap();
        assertFalse(bpm.isBootstrapping());
        assertEquals((byte) 7, onDisk(id));
        assertThrows(IllegalStateException.class, bpm::completeBootstrap);

        Page again = bpm.fetchPage(id);
        assertFalse(again.isDirty());
        modify(again, (byte) 8, Constants.INVALID_LSN);
        assertTrue(bpm.unpinPage(id, false));
        assertThrows(IllegalStateException.class, bpm::flushAllPages);
        assertEquals((byte) 7, onDisk(id));
    }

    @Test
    void onlyBootstrapPoolsCanCompleteBootstrap() throws IOException {
        BufferPoolManager legacy = new BufferPoolManager(1, store);
        BufferPoolManager strict = new BufferPoolManager(1, store, wal);
        assertFalse(legacy.isBootstrapping());
        assertFalse(strict.isBootstrapping());
        assertThrows(IllegalStateException.class, legacy::completeBootstrap);
        assertThrows(IllegalStateException.class, strict::completeBootstrap);
    }

    @Test
    void legacyPoolReportsNoWalEnforcementAndNoController() {
        BufferPoolManager bpm = new BufferPoolManager(1, store);
        assertFalse(bpm.isWalEnforced());
        assertNull(bpm.getWalController());
    }

    @Test
    void strictPoolReportsEnforcementAndTheSuppliedController() {
        BufferPoolManager bpm = new BufferPoolManager(1, dm, wal);
        assertTrue(bpm.isWalEnforced());
        assertSame(wal, bpm.getWalController());
    }

    @Test
    void bootstrapPoolReportsEnforcementOnlyAfterCompletion() throws IOException {
        BufferPoolManager bpm = BufferPoolManager.forBootstrap(1, dm, wal);
        assertFalse(bpm.isWalEnforced());
        assertSame(wal, bpm.getWalController());

        bpm.completeBootstrap();

        assertTrue(bpm.isWalEnforced());
        assertSame(wal, bpm.getWalController());
    }

    @Test
    void realLogManagerIsForcedThroughThePageLsn() throws IOException {
        try (LogManager log = LogManager.open(tempDir.resolve("wal_pool.db.wal"))) {
            BufferPoolManager bpm = new BufferPoolManager(1, dm, log);
            long lsn = log.appendBegin(1L);
            assertTrue(log.getFlushedLSN() <= lsn);
            int id = dirtyPage(bpm, lsn);

            assertTrue(bpm.flushPage(id));

            assertTrue(log.getFlushedLSN() > lsn);
            assertEquals((byte) 0x5A, onDisk(id));

            Page page = bpm.fetchPage(id);
            modify(page, (byte) 0x11, log.getNextLSN() + 1); // never appended
            assertTrue(bpm.unpinPage(id, false));
            assertThrows(IllegalArgumentException.class, () -> bpm.flushPage(id));
            assertEquals((byte) 0x5A, onDisk(id));
        }
    }

    private final class Wal implements WalLogController {
        boolean fail;
        boolean unusable;

        @Override
        public void flushTo(long targetLSN) throws IOException {
            events.add("wal:" + targetLSN);
            if (fail) {
                throw new IOException("Simulated WAL force failure");
            }
        }

        @Override
        public boolean isUnusable() {
            return unusable;
        }
    }

    private final class Store implements BufferPoolManager.PageStore {
        boolean failWrite;
        boolean failForce;

        @Override
        public int getPageCount() {
            return dm.getPageCount();
        }

        @Override
        public int allocatePage() throws IOException {
            return dm.allocatePage();
        }

        @Override
        public void readPage(int pageId, byte[] pageData) throws IOException {
            dm.readPage(pageId, pageData);
        }

        @Override
        public void writePage(int pageId, byte[] pageData) throws IOException {
            if (failWrite) {
                throw new IOException("Simulated page write failure");
            }
            events.add("write:" + pageId);
            dm.writePage(pageId, pageData);
        }

        @Override
        public void flush() throws IOException {
            if (failForce) {
                throw new IOException("Simulated database force failure");
            }
            dm.flush();
        }
    }
}
