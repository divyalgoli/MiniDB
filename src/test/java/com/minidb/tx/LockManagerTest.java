package com.minidb.tx;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LockManagerTest {

    @Test
    void sharedLocksAllowConcurrentReadersAndExcludeWritersUntilUnlockAll() throws Exception {
        LockManager lm = new LockManager();
        LockResource t1 = LockResource.table(1);
        LockResource t2 = LockResource.table(2);
        TransactionId tx1 = new TransactionId(1);
        TransactionId tx2 = new TransactionId(2);
        TransactionId tx3 = new TransactionId(3);
        TransactionId tx4 = new TransactionId(4);

        lm.lockShared(tx1, t1);
        lm.lockShared(tx2, t1);
        assertEquals(Optional.of(LockMode.SHARED), lm.getHeldMode(tx1, t1));
        assertEquals(Optional.of(LockMode.SHARED), lm.getHeldMode(tx2, t1));

        // Independent table t2 proceeds immediately in EXCLUSIVE mode without blocking t1 readers.
        lm.lockExclusive(tx4, t2);
        assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx4, t2));
        lm.unlockAll(tx4);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            CountDownLatch writerQueued = new CountDownLatch(1);
            Future<?> writerFuture = pool.submit(() -> {
                writerQueued.countDown();
                lm.lockExclusive(tx3, t1);
            });
            assertTrue(writerQueued.await(5, TimeUnit.SECONDS));
            waitForQueuedWaiter(lm, t1);
            assertFalse(writerFuture.isDone());

            // Fresh reader arriving behind queued X waiter also queues (writer starvation prevention).
            TransactionId tx5 = new TransactionId(5);
            Future<?> queuedReader = pool.submit(() -> lm.lockShared(tx5, t1));
            waitForMinimumWaiters(lm, t1);

            lm.unlockAll(tx1);
            assertFalse(writerFuture.isDone()); // tx2 still holds S

            lm.unlockAll(tx2);
            writerFuture.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx3, t1));
            assertFalse(queuedReader.isDone());

            lm.unlockAll(tx3);
            queuedReader.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.SHARED), lm.getHeldMode(tx5, t1));
            lm.unlockAll(tx5);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());
    }

    @Test
    void soleHolderUpgradesAheadOfQueuedExclusiveWaiterAndMultiHolderUpgradesFairly() throws Exception {
        LockManager lm = new LockManager();
        LockResource t1 = LockResource.table(1);
        TransactionId tx1 = new TransactionId(1);
        TransactionId tx2 = new TransactionId(2);
        TransactionId tx3 = new TransactionId(3);

        // Scenario A: Sole S holder upgrades immediately ahead of an already-queued X waiter (no deadlock).
        lm.lockShared(tx1, t1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> tx2Writer = pool.submit(() -> lm.lockExclusive(tx2, t1));
            waitForQueuedWaiter(lm, t1);

            lm.lockExclusive(tx1, t1); // sole holder upgrade must succeed immediately!
            assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx1, t1));
            assertFalse(tx2Writer.isDone());

            lm.unlockAll(tx1);
            tx2Writer.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx2, t1));
            lm.unlockAll(tx2);
        }

        // Scenario B: Two S holders (tx1, tx2) plus queued fresh X (tx3); tx1 upgrade has priority ahead of tx3.
        lm.lockShared(tx1, t1);
        lm.lockShared(tx2, t1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> tx3FreshX = pool.submit(() -> lm.lockExclusive(tx3, t1));
            waitForQueuedWaiter(lm, t1);

            Future<?> tx1Upgrade = pool.submit(() -> lm.lockExclusive(tx1, t1));
            while (!lm.snapshotWaitForGraph().getOrDefault(tx1, Set.of()).contains(tx2)) {
                Thread.onSpinWait();
            }

            // tx2 unlocks -> tx1 upgrade grants ahead of tx3 fresh X!
            lm.unlockAll(tx2);
            tx1Upgrade.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx1, t1));
            assertFalse(tx3FreshX.isDone());

            lm.unlockAll(tx1);
            tx3FreshX.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.EXCLUSIVE), lm.getHeldMode(tx3, t1));
            lm.unlockAll(tx3);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());
    }

    @Test
    void detectsTwoWayThreeWayAndConversionDeadlocksAndCleansWfgOnInterrupt() throws Exception {
        LockManager lm = new LockManager();
        LockResource r1 = LockResource.table(1);
        LockResource r2 = LockResource.table(2);
        LockResource r3 = LockResource.table(3);
        TransactionId tx1 = new TransactionId(1);
        TransactionId tx2 = new TransactionId(2);
        TransactionId tx3 = new TransactionId(3);

        // 1. Two-way cycle + three-way cycle (including S queued behind X)
        lm.lockExclusive(tx1, r1);
        lm.lockExclusive(tx2, r2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> tx1WaitR2 = pool.submit(() -> lm.lockExclusive(tx1, r2));
            waitForQueuedWaiter(lm, r2);

            // tx2 requesting r1 completes cycle tx2 -> tx1 -> tx2 deterministically.
            assertThrows(DeadlockException.class, () -> lm.lockExclusive(tx2, r1));
            // Victim tx2 still holds r2 until unlockAll; WFG must no longer contain any edge from tx2 -> tx1.
            assertFalse(lm.snapshotWaitForGraph().containsKey(tx2));

            lm.unlockAll(tx2);
            tx1WaitR2.get(5, TimeUnit.SECONDS);
            lm.unlockAll(tx1);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());

        // 2. S->X conversion deadlock between two S holders
        lm.lockShared(tx1, r1);
        lm.lockShared(tx2, r1);
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> tx1Upgrade = pool.submit(() -> lm.lockExclusive(tx1, r1));
            while (!lm.snapshotWaitForGraph().getOrDefault(tx1, Set.of()).contains(tx2)) {
                Thread.onSpinWait();
            }
            assertThrows(DeadlockException.class, () -> lm.lockExclusive(tx2, r1));
            lm.unlockAll(tx2);
            tx1Upgrade.get(5, TimeUnit.SECONDS);
            lm.unlockAll(tx1);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());

        // 3. Three-way transitive cycle involving S queued behind pending X waiter:
        // tx1 holds X(r1); tx2 holds S(r2) & waits for X(r1); tx3 holds X(r3) & requests S(r2) behind fresh X?
        // Simpler deterministic 3-way: tx1(X:r1), tx2(X:r2), tx3(X:r3);
        // tx1 waits X(r2), tx2 waits X(r3), then tx3 requests S(r1) -> tx3->tx1->tx2->tx3 cycle!
        lm.lockExclusive(tx1, r1);
        lm.lockExclusive(tx2, r2);
        lm.lockExclusive(tx3, r3);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<?> w1 = pool.submit(() -> lm.lockExclusive(tx1, r2));
            waitForQueuedWaiter(lm, r2);
            Future<?> w2 = pool.submit(() -> lm.lockExclusive(tx2, r3));
            waitForQueuedWaiter(lm, r3);

            Map<TransactionId, Set<TransactionId>> snapshot = lm.snapshotWaitForGraph();
            assertEquals(Set.of(tx2), snapshot.get(tx1));
            assertEquals(Set.of(tx3), snapshot.get(tx2));

            assertThrows(DeadlockException.class, () -> lm.lockShared(tx3, r1));
            lm.unlockAll(tx3);
            w2.get(5, TimeUnit.SECONDS);
            lm.unlockAll(tx2);
            w1.get(5, TimeUnit.SECONDS);
            lm.unlockAll(tx1);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());

        // 4. Waiting thread interrupt cleans up waiter, WFG edge, and signals compatible waiters behind it.
        lm.lockShared(tx1, r1);
        AtomicReference<Thread> tx2Thread = new AtomicReference<>();
        CountDownLatch tx2AboutToWait = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            tx2Thread.set(Thread.currentThread());
            tx2AboutToWait.countDown();
            assertThrows(TransactionException.class, () -> lm.lockExclusive(tx2, r1));
            assertTrue(Thread.currentThread().isInterrupted());
        });
        waiter.start();
        assertTrue(tx2AboutToWait.await(5, TimeUnit.SECONDS));
        waitForQueuedWaiter(lm, r1);

        // tx3 queues as S behind tx2(X)
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<?> sWaiter = pool.submit(() -> lm.lockShared(tx3, r1));
            while (!lm.snapshotWaitForGraph().getOrDefault(tx3, Set.of()).contains(tx2)) {
                Thread.onSpinWait();
            }

            tx2Thread.get().interrupt();
            waiter.join(5000);
            assertFalse(waiter.isAlive());

            // Removing interrupted tx2(X) unblocks tx3(S) immediately while tx1(S) still holds S!
            sWaiter.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(LockMode.SHARED), lm.getHeldMode(tx3, r1));
            lm.unlockAll(tx1);
            lm.unlockAll(tx3);
        }
        assertTrue(lm.snapshotWaitForGraph().isEmpty());
    }

    private static void waitForQueuedWaiter(LockManager lm, LockResource res) {
        while (!lm.hasQueuedWaiters(res)) {
            Thread.onSpinWait();
        }
    }

    private static void waitForMinimumWaiters(LockManager lm, LockResource res) {
        while (lm.snapshotWaitForGraph().size() < 2 || !lm.hasQueuedWaiters(res)) {
            Thread.onSpinWait();
        }
    }
}
