package com.minidb.tx;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Strict two-phase lock manager over {@link LockResource}s supporting {@link LockMode#SHARED} and
 * {@link LockMode#EXCLUSIVE} locks, upgrade priority, FIFO fresh queueing, and deterministic
 * Wait-For Graph (WFG) cycle detection.
 *
 * <p>No per-resource unlock API is exposed; all held locks for a transaction are released together
 * via {@link #unlockAll(TransactionId)} after transaction completion.
 */
public final class LockManager {

    private static final class LockRequest {
        private final TransactionId txnId;
        private final LockMode mode;
        private final boolean upgrade;
        private final Condition condition;

        private LockRequest(TransactionId txnId, LockMode mode, boolean upgrade, Condition condition) {
            this.txnId = txnId;
            this.mode = mode;
            this.upgrade = upgrade;
            this.condition = condition;
        }
    }

    private static final class ResourceState {
        private final Map<TransactionId, LockMode> holders = new LinkedHashMap<>();
        private final List<LockRequest> waiters = new ArrayList<>();
    }

    private final ReentrantLock lockTableMutex = new ReentrantLock();
    private final Map<LockResource, ResourceState> resources = new HashMap<>();
    private final Map<TransactionId, Set<LockResource>> heldByTxn = new HashMap<>();
    private volatile Consumer<TransactionId> beforeUnlockAllHook = txnId -> { };

    public void lockShared(TransactionId txnId, LockResource resource) {
        acquire(txnId, resource, LockMode.SHARED);
    }

    public void lockExclusive(TransactionId txnId, LockResource resource) {
        acquire(txnId, resource, LockMode.EXCLUSIVE);
    }

    /**
     * Releases all locks held by {@code txnId} and signals any waiters that become eligible.
     */
    public void unlockAll(TransactionId txnId) {
        Objects.requireNonNull(txnId, "txnId must not be null");
        beforeUnlockAllHook.accept(txnId);

        lockTableMutex.lock();
        try {
            Set<LockResource> held = heldByTxn.remove(txnId);
            if (held == null || held.isEmpty()) {
                return;
            }
            for (LockResource resource : held) {
                ResourceState state = resources.get(resource);
                if (state == null) {
                    continue;
                }
                state.holders.remove(txnId);
                if (state.holders.isEmpty() && state.waiters.isEmpty()) {
                    resources.remove(resource);
                } else {
                    signalEligibleWaiters(state);
                }
            }
        } finally {
            lockTableMutex.unlock();
        }
    }

    public Optional<LockMode> getHeldMode(TransactionId txnId, LockResource resource) {
        Objects.requireNonNull(txnId, "txnId must not be null");
        Objects.requireNonNull(resource, "resource must not be null");
        lockTableMutex.lock();
        try {
            ResourceState state = resources.get(resource);
            return state == null ? Optional.empty() : Optional.ofNullable(state.holders.get(txnId));
        } finally {
            lockTableMutex.unlock();
        }
    }

    public Set<LockResource> getHeldResources(TransactionId txnId) {
        Objects.requireNonNull(txnId, "txnId must not be null");
        lockTableMutex.lock();
        try {
            Set<LockResource> set = heldByTxn.get(txnId);
            return set == null ? Set.of() : Set.copyOf(set);
        } finally {
            lockTableMutex.unlock();
        }
    }

    public boolean hasQueuedWaiters(LockResource resource) {
        Objects.requireNonNull(resource, "resource must not be null");
        lockTableMutex.lock();
        try {
            ResourceState state = resources.get(resource);
            return state != null && !state.waiters.isEmpty();
        } finally {
            lockTableMutex.unlock();
        }
    }

    /**
     * Computes live wait-for adjacency edges directly from active resource queues (diagnostics & testing).
     */
    public Map<TransactionId, Set<TransactionId>> snapshotWaitForGraph() {
        lockTableMutex.lock();
        try {
            return buildWaitForGraph(null, null, -1);
        } finally {
            lockTableMutex.unlock();
        }
    }

    void setBeforeUnlockAllHook(Consumer<TransactionId> hook) {
        this.beforeUnlockAllHook = Objects.requireNonNull(hook, "hook must not be null");
    }

    private void acquire(TransactionId txnId, LockResource resource, LockMode requestedMode) {
        Objects.requireNonNull(txnId, "txnId must not be null");
        Objects.requireNonNull(resource, "resource must not be null");
        Objects.requireNonNull(requestedMode, "requestedMode must not be null");

        lockTableMutex.lock();
        try {
            ResourceState state = resources.computeIfAbsent(resource, r -> new ResourceState());
            LockMode current = state.holders.get(txnId);

            if (current == LockMode.EXCLUSIVE || (current == LockMode.SHARED && requestedMode == LockMode.SHARED)) {
                return;
            }

            boolean isUpgrade = (current == LockMode.SHARED && requestedMode == LockMode.EXCLUSIVE);
            int insertIndex = computeInsertIndex(state, isUpgrade);

            if (canGrantImmediate(state, txnId, requestedMode, isUpgrade, insertIndex)) {
                grant(state, resource, txnId, requestedMode);
                return;
            }

            LockRequest req = new LockRequest(txnId, requestedMode, isUpgrade, lockTableMutex.newCondition());
            Map<TransactionId, Set<TransactionId>> wfg = buildWaitForGraph(resource, req, insertIndex);
            if (wouldCreateCycle(wfg, txnId)) {
                throw new DeadlockException(
                        "Deadlock detected while " + txnId + " requested " + requestedMode + " on " + resource
                );
            }

            state.waiters.add(insertIndex, req);
            boolean granted = false;
            try {
                while (!canGrantQueued(state, req)) {
                    req.condition.await();
                }
                state.waiters.remove(req);
                grant(state, resource, txnId, requestedMode);
                granted = true;
                signalEligibleWaiters(state);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new TransactionException(
                        "Interrupted while " + txnId + " waited for " + requestedMode + " on " + resource,
                        ex
                );
            } finally {
                if (!granted) {
                    state.waiters.remove(req);
                    if (state.holders.isEmpty() && state.waiters.isEmpty()) {
                        resources.remove(resource);
                    } else {
                        signalEligibleWaiters(state);
                    }
                }
            }
        } finally {
            lockTableMutex.unlock();
        }
    }

    private static int computeInsertIndex(ResourceState state, boolean isUpgrade) {
        if (!isUpgrade) {
            return state.waiters.size();
        }
        int idx = 0;
        while (idx < state.waiters.size() && state.waiters.get(idx).upgrade) {
            idx++;
        }
        return idx;
    }

    private static boolean canGrantImmediate(
            ResourceState state,
            TransactionId txnId,
            LockMode mode,
            boolean isUpgrade,
            int insertIndex
    ) {
        if (isUpgrade) {
            // Sole S holder upgrades immediately ahead of fresh X/S waiters, provided no earlier UPGRADE waits.
            return insertIndex == 0 && state.holders.size() == 1 && state.holders.containsKey(txnId);
        }
        if (!state.waiters.isEmpty()) {
            return false;
        }
        if (mode == LockMode.EXCLUSIVE) {
            return state.holders.isEmpty();
        }
        return !state.holders.containsValue(LockMode.EXCLUSIVE);
    }

    private static boolean canGrantQueued(ResourceState state, LockRequest req) {
        int myIndex = state.waiters.indexOf(req);
        if (myIndex < 0) {
            return false;
        }
        if (req.upgrade) {
            return myIndex == 0 && state.holders.size() == 1 && state.holders.containsKey(req.txnId);
        }
        if (req.mode == LockMode.EXCLUSIVE) {
            return myIndex == 0 && state.holders.isEmpty();
        }
        if (state.holders.containsValue(LockMode.EXCLUSIVE)) {
            return false;
        }
        for (int i = 0; i < myIndex; i++) {
            LockRequest earlier = state.waiters.get(i);
            if (!req.mode.isCompatibleWith(earlier.mode)) {
                return false;
            }
        }
        return true;
    }

    private void grant(ResourceState state, LockResource resource, TransactionId txnId, LockMode mode) {
        state.holders.put(txnId, mode);
        heldByTxn.computeIfAbsent(txnId, id -> new LinkedHashSet<>()).add(resource);
    }

    private static void signalEligibleWaiters(ResourceState state) {
        for (int i = 0; i < state.waiters.size(); i++) {
            LockRequest w = state.waiters.get(i);
            if (canGrantQueued(state, w)) {
                w.condition.signal();
                if (w.mode == LockMode.EXCLUSIVE) {
                    break;
                }
            } else {
                break;
            }
        }
    }

    private Map<TransactionId, Set<TransactionId>> buildWaitForGraph(
            LockResource candidateResource,
            LockRequest candidateReq,
            int candidateInsertIndex
    ) {
        Map<TransactionId, Set<TransactionId>> graph = new HashMap<>();
        for (Map.Entry<LockResource, ResourceState> entry : resources.entrySet()) {
            LockResource res = entry.getKey();
            ResourceState state = entry.getValue();

            List<LockRequest> effectiveWaiters;
            if (res.equals(candidateResource) && candidateReq != null) {
                effectiveWaiters = new ArrayList<>(state.waiters.size() + 1);
                effectiveWaiters.addAll(state.waiters);
                effectiveWaiters.add(candidateInsertIndex, candidateReq);
            } else {
                effectiveWaiters = state.waiters;
            }

            for (int pos = 0; pos < effectiveWaiters.size(); pos++) {
                LockRequest waiter = effectiveWaiters.get(pos);
                Set<TransactionId> targets = graph.computeIfAbsent(waiter.txnId, k -> new HashSet<>());

                for (Map.Entry<TransactionId, LockMode> holder : state.holders.entrySet()) {
                    TransactionId holderTxn = holder.getKey();
                    if (!holderTxn.equals(waiter.txnId) && !waiter.mode.isCompatibleWith(holder.getValue())) {
                        targets.add(holderTxn);
                    }
                }

                for (int prev = 0; prev < pos; prev++) {
                    LockRequest ahead = effectiveWaiters.get(prev);
                    if (!ahead.txnId.equals(waiter.txnId) && !waiter.mode.isCompatibleWith(ahead.mode)) {
                        targets.add(ahead.txnId);
                    }
                }
            }
        }
        return graph;
    }

    private static boolean wouldCreateCycle(Map<TransactionId, Set<TransactionId>> graph, TransactionId start) {
        Set<TransactionId> initialNeighbors = graph.get(start);
        if (initialNeighbors == null || initialNeighbors.isEmpty()) {
            return false;
        }
        Set<TransactionId> visited = new HashSet<>();
        Deque<TransactionId> stack = new ArrayDeque<>(initialNeighbors);
        while (!stack.isEmpty()) {
            TransactionId curr = stack.pop();
            if (curr.equals(start)) {
                return true;
            }
            if (visited.add(curr)) {
                Set<TransactionId> next = graph.get(curr);
                if (next != null) {
                    for (TransactionId neighbor : next) {
                        if (!visited.contains(neighbor)) {
                            stack.push(neighbor);
                        }
                    }
                }
            }
        }
        return false;
    }
}
