package com.minidb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** A real database channel and sidecar lock with injectable failures, recording the calls made. */
final class FaultyStorage {

    /** Operation names: size, read, write, truncate, force, close, lockOpen, tryLock, release, lockClose. */
    final List<String> events = new ArrayList<>();
    private final Map<String, Throwable> failures = new HashMap<>();
    /** When set, this write first stores this many bytes as a short write. */
    int shortWrite;
    /** When set, the next call of this operation interrupts the thread before doing real I/O. */
    String interruptOn;

    void fail(String operation, Throwable failure) {
        failures.put(operation, failure);
    }

    DiskManager open(Path path) throws IOException {
        return new DiskManager(path, this::openChannel, this::openLock);
    }

    private void before(String operation) throws IOException {
        events.add(operation);
        if (operation.equals(interruptOn)) {
            interruptOn = null;
            Thread.currentThread().interrupt();
        }
        raise(failures.remove(operation));
    }

    private static void raise(Throwable failure) throws IOException {
        if (failure instanceof IOException io) {
            throw io;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }

    private DiskManager.PageChannel openChannel(Path path) throws IOException {
        FileChannel file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        return new DiskManager.PageChannel() {
            @Override
            public long size() throws IOException {
                before("size");
                return file.size();
            }

            @Override
            public int read(ByteBuffer dst, long position) throws IOException {
                before("read");
                return file.read(dst, position);
            }

            @Override
            public int write(ByteBuffer src, long position) throws IOException {
                if (shortWrite > 0) {
                    ByteBuffer part = src.slice(src.position(), shortWrite);
                    shortWrite = 0;
                    int written = file.write(part, position);
                    src.position(src.position() + written);
                    return written;
                }
                before("write");
                return file.write(src, position);
            }

            @Override
            public void truncate(long size) throws IOException {
                before("truncate");
                file.truncate(size);
            }

            @Override
            public void force(boolean metaData) throws IOException {
                before("force");
                file.force(metaData);
            }

            /** Always closes the real channel, then reports any injected failure. */
            @Override
            public void close() throws IOException {
                file.close();
                before("close");
            }
        };
    }

    private DatabaseFileLock.LockFile openLock(Path lockPath) throws IOException {
        before("lockOpen");
        DatabaseFileLock.LockFile real = DatabaseFileLock.openSidecar(lockPath);
        return new DatabaseFileLock.LockFile() {
            @Override
            public DatabaseFileLock.Lock tryLock() throws IOException {
                before("tryLock");
                DatabaseFileLock.Lock lock = real.tryLock();
                return lock == null ? null : () -> {
                    before("release");
                    lock.release();
                };
            }

            /** Always closes the real sidecar, so temporary directories can be removed. */
            @Override
            public void close() throws IOException {
                real.close();
                before("lockClose");
            }
        };
    }
}
