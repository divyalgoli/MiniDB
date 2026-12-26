package com.minidb.tx;

import com.minidb.common.Constants;
import com.minidb.storage.BufferPoolManager;
import com.minidb.storage.DiskManager;
import com.minidb.storage.Page;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A real log, strict pool and one existing page, with injectable WAL channel failures. */
abstract class TxPageMutatorFixture {

    static final LockResource TABLE = LockResource.table(1);

    @TempDir
    Path tempDir;

    final Ops ops = new Ops();
    LogManager log;
    LockManager locks;
    TransactionManager manager;
    DiskManager disk;
    BufferPoolManager pool;
    TxPageMutator mutator;
    int pageId;

    @BeforeEach
    void openFixture() throws IOException {
        log = LogManager.open(tempDir.resolve("mutator.wal"), ops);
        locks = new LockManager();
        manager = new TransactionManager(log, locks);
        disk = new DiskManager(tempDir.resolve("mutator.db"));
        pool = new BufferPoolManager(4, disk, log);
        mutator = new TxPageMutator(manager, pool);
        pageId = pool.newPage().getPageId();
        pool.unpinPage(pageId, false);
    }

    @AfterEach
    void closeFixture() throws IOException {
        disk.close();
        log.close();
    }

    /**
     * A manager takes one mutator, so another one replaces the manager. Call before beginning.
     */
    TxPageMutator newMutator(BufferPoolManager target, TxPageMutator.ImageInstaller installer) {
        manager = new TransactionManager(log, locks);
        mutator = new TxPageMutator(manager, target, installer);
        return mutator;
    }

    Transaction beginWithLock() throws IOException {
        Transaction tx = manager.begin(true);
        manager.acquireExclusiveLock(tx, TABLE);
        return tx;
    }

    static PageEdit<Void> fill(int offset, int length, int value) {
        return scratch -> {
            for (int i = offset; i < offset + length; i++) {
                scratch.getData()[i] = (byte) value;
            }
            return null;
        };
    }

    byte[] pageImage() throws IOException {
        Page page = pool.fetchPage(pageId);
        page.lockRead();
        try {
            return page.getData().clone();
        } finally {
            page.unlockRead();
            pool.unpinPage(pageId, false);
        }
    }

    static byte[] imageWith(int offset, int length, int value) {
        byte[] image = new byte[Constants.PAGE_SIZE];
        for (int i = offset; i < offset + length; i++) {
            image[i] = (byte) value;
        }
        return image;
    }

    /** No pin and no latch may be left behind. */
    void assertPageReleased() throws Exception {
        Page page = pool.fetchPage(pageId);
        try {
            assertEquals(1, page.getPinCount());
            CompletableFuture.runAsync(() -> {
                page.lockWrite();
                page.unlockWrite();
            }).get(10, TimeUnit.SECONDS);
        } finally {
            pool.unpinPage(pageId, false);
        }
    }

    static final class Ops implements LogManager.WalFileOps {

        /** Thrown by the next write, once, after {@link #writesBeforeFailure} successful ones. */
        Throwable nextWriteFailure;
        int writesBeforeFailure;
        boolean failTruncate;

        /** Run once around a channel call, after skipping the given number of calls. */
        private Runnable readHook;
        private int readsBeforeHook;
        private boolean readHookAfter;
        private Runnable writeHook;
        private int writesBeforeHook;
        private Runnable forceHook;

        void beforeRead(int skipped, Runnable hook) {
            readHook = hook;
            readsBeforeHook = skipped;
            readHookAfter = false;
        }

        void afterRead(int skipped, Runnable hook) {
            beforeRead(skipped, hook);
            readHookAfter = true;
        }

        void beforeWrite(int skipped, Runnable hook) {
            writeHook = hook;
            writesBeforeHook = skipped;
        }

        void afterNextForce(Runnable hook) {
            forceHook = hook;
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
                    Runnable due = null;
                    if (readHook != null && readsBeforeHook-- == 0) {
                        due = readHook;
                        readHook = null;
                    }
                    if (due != null && !readHookAfter) {
                        due.run();
                    }
                    int read = fc.read(dst, position);
                    if (due != null && readHookAfter) {
                        due.run();
                    }
                    return read;
                }

                @Override
                public int write(ByteBuffer src, long position) throws IOException {
                    if (writeHook != null && writesBeforeHook-- == 0) {
                        Runnable due = writeHook;
                        writeHook = null;
                        due.run();
                    }
                    if (nextWriteFailure != null && writesBeforeFailure > 0) {
                        writesBeforeFailure--;
                        return fc.write(src, position);
                    }
                    Throwable failure = nextWriteFailure;
                    nextWriteFailure = null;
                    if (failure instanceof IOException io) {
                        throw io;
                    }
                    if (failure instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    if (failure instanceof Error error) {
                        throw error;
                    }
                    return fc.write(src, position);
                }

                @Override
                public void truncate(long size) throws IOException {
                    if (failTruncate) {
                        throw new IOException("Simulated truncate failure");
                    }
                    fc.truncate(size);
                }

                @Override
                public void force(boolean metaData) throws IOException {
                    fc.force(metaData);
                    if (forceHook != null) {
                        Runnable due = forceHook;
                        forceHook = null;
                        due.run();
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
