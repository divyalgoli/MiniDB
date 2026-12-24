package com.minidb.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exclusive ownership of one database file, held through a {@code <database>.lock} sidecar file.
 *
 * <p>The sidecar is used instead of the database file because its channel never does I/O, so an
 * interrupt cannot close it, and because on some systems closing <em>any</em> channel of a file
 * drops the process's locks on that file. For the same reason an in-process registry is consulted
 * before a sidecar channel is opened: a rejected second opener must not open and close one.
 *
 * <p>The sidecar file is never deleted: deleting it could let two processes lock different files.
 */
final class DatabaseFileLock {

    /** The sidecar channel. */
    interface LockFile {
        /** Returns {@code null} if another process holds the lock. */
        Lock tryLock() throws IOException;

        void close() throws IOException;
    }

    interface Lock {
        void release() throws IOException;
    }

    @FunctionalInterface
    interface Opener {
        LockFile open(Path lockPath) throws IOException;
    }

    private static final Set<Path> OPEN = ConcurrentHashMap.newKeySet();

    private final Path databasePath;
    private LockFile file;
    private Lock lock;

    private DatabaseFileLock(Path databasePath) {
        this.databasePath = databasePath;
    }

    /**
     * @param databasePath the database file's real path
     * @throws IOException if the database is already open or the lock cannot be taken
     */
    static DatabaseFileLock acquire(Path databasePath, Opener opener) throws IOException {
        if (!OPEN.add(databasePath)) {
            throw new IOException("Database file is already open in this process: " + databasePath);
        }
        DatabaseFileLock result = new DatabaseFileLock(databasePath);
        try {
            result.file = opener.open(databasePath.resolveSibling(databasePath.getFileName() + ".lock"));
            try {
                result.lock = result.file.tryLock();
            } catch (OverlappingFileLockException ex) {
                throw new IOException("Database file is already locked in this process: " + databasePath, ex);
            }
            if (result.lock == null) {
                throw new IOException("Database file is locked by another process: " + databasePath);
            }
            return result;
        } catch (Throwable failure) {
            result.release(failure);
            throw failure;
        }
    }

    /**
     * Releases the lock and closes the sidecar, attempting both. The registry entry is removed only
     * if the lock is certainly gone: the channel closed normally, or no lock was ever taken.
     * Otherwise it stays for the life of the process.
     *
     * @param primary an earlier failure, or {@code null}
     * @return the failure to report: {@code primary} if set, else the first one raised here, with
     *         later ones suppressed
     */
    Throwable release(Throwable primary) {
        Throwable failure = primary;
        if (lock != null) {
            try {
                lock.release();
            } catch (Throwable t) {
                failure = combine(failure, t);
            }
        }
        boolean channelClosed = false;
        if (file != null) {
            try {
                file.close();
                channelClosed = true;
            } catch (Throwable t) {
                failure = combine(failure, t);
            }
        }
        if (lock == null || channelClosed) {
            OPEN.remove(databasePath);
        }
        return failure;
    }

    static Throwable combine(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        if (primary != next) {
            primary.addSuppressed(next);
        }
        return primary;
    }

    static LockFile openSidecar(Path lockPath) throws IOException {
        FileChannel channel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        return new LockFile() {
            @Override
            public Lock tryLock() throws IOException {
                FileLock held = channel.tryLock();
                return held == null ? null : held::release;
            }

            @Override
            public void close() throws IOException {
                channel.close();
            }
        };
    }
}
