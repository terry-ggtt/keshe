package io.orchestrix.resource;

import java.util.*;
import java.util.function.LongSupplier;
import static io.orchestrix.common.Models.*;

/** One resource shard. Its owner and waiter transitions share one local critical section. */
public final class LockTable {
    public record Update(UUID requestId, AttemptKey target, LockReply reply, boolean revoked) {}
    private record Held(ResourceLock lock, long deadline) {}
    private record Waiting(UUID requestId, AttemptKey key, long generation) {}
    private static final class Slot {
        Held held;
        final ArrayDeque<Waiting> queue = new ArrayDeque<>();
    }
    private final String nodeId;
    private final long lease;
    private final LongSupplier clock;
    private final Map<String, Slot> slots = new TreeMap<>();
    private final Map<AttemptKey, Phase> phases = new HashMap<>();
    private long token;
    private long generation;

    /** Creates a shard with its own monotonic clock and fencing range. @param nodeId shard identity @param lease lease milliseconds @param epoch persistent node epoch @param clock monotonic nanoseconds */
    public LockTable(String nodeId, long lease, long epoch, LongSupplier clock) {
        this.nodeId = nodeId;
        this.lease = lease;
        this.clock = clock;
        token = Math.multiplyExact(epoch, 1L << 32);
        generation = token;
    }

    /** Grants or queues an exclusive request. @param requestId IPC correlation @param request requested resource and owner @return notifications in mutation order */
    public synchronized List<Update> acquire(UUID requestId, LockRequest request) {
        if (phases.get(request.key()) == Phase.SHRINKING) throw new IllegalStateException("2PL violation: attempt is SHRINKING");
        Slot slot = slots.computeIfAbsent(request.resourceId(), id -> new Slot());
        phases.putIfAbsent(request.key(), Phase.GROWING);
        if (slot.held == null) return List.of(grant(slot, request.resourceId(), request.key(), requestId));
        if (slot.held.lock.owner().equals(request.key()))
            return List.of(new Update(requestId, request.key(), new LockReply(slot.held.lock, null), false));
        for (Waiting existing : slot.queue) {
            if (!existing.key.equals(request.key())) continue;
            if (existing.requestId.equals(requestId)) return List.of(waitUpdate(request.resourceId(), slot, existing));
            throw new IllegalStateException("Attempt already queued for " + request.resourceId());
        }
        Waiting wait = new Waiting(requestId, request.key(), ++generation);
        slot.queue.add(wait);
        return List.of(waitUpdate(request.resourceId(), slot, wait));
    }

    /** Renews a current lease or checks a fenced operation. @param request owner, resource and token @param renew true to extend @return effective lock */
    public synchronized ResourceLock use(LockRequest request, boolean renew) {
        Slot slot = slots.get(request.resourceId());
        requireOwner(slot, request);
        if (renew) slot.held = held(request.resourceId(), request.key(), request.token());
        return slot.held.lock;
    }

    /** Releases an owned lease and enters shrinking phase. @param request owner, resource and token @return grants and revised waits */
    public synchronized List<Update> release(LockRequest request) {
        Slot slot = slots.get(request.resourceId());
        requireOwner(slot, request);
        phases.put(request.key(), Phase.SHRINKING);
        return advance(request.resourceId(), slot);
    }

    /** Removes attempts belonging to a lost worker, or one exact attempt. @param worker worker ID @param key exact identity or null @return grants and revised waits */
    public synchronized List<Update> cleanup(String worker, AttemptKey key) {
        java.util.function.Predicate<AttemptKey> matches = attempt -> key == null ? attempt.workerId().equals(worker) : attempt.equals(key);
        phases.keySet().removeIf(matches);
        List<Update> result = new ArrayList<>();
        slots.forEach((resource, slot) -> {
            slot.queue.removeIf(wait -> matches.test(wait.key));
            if (slot.held != null && matches.test(slot.held.lock.owner())) result.addAll(advance(resource, slot));
        });
        return result;
    }

    /** Expires leases using the shard clock. @return revocations and follow-up grants */
    public synchronized List<Update> expire() {
        List<Update> result = new ArrayList<>();
        slots.forEach((resource, slot) -> {
            if (slot.held == null || clock.getAsLong() < slot.held.deadline) return;
            var lock = slot.held.lock;
            phases.put(lock.owner(), Phase.SHRINKING);
            result.add(new Update(null, lock.owner(), new LockReply(lock, null), true));
            result.addAll(advance(resource, slot));
        });
        return result;
    }

    /** Checks the exact wait incarnation against current shard state. @param edge suspected waiting edge @return true if still valid */
    public synchronized boolean valid(WaitEdge edge) {
        Slot slot = slots.get(edge.resourceId());
        return slot != null && slot.held != null && clock.getAsLong() < slot.held.deadline
                && slot.held.lock.owner().equals(edge.owner())
                && slot.queue.stream().anyMatch(wait -> wait.key.equals(edge.waiter()) && wait.generation == edge.generation());
    }

    /** Copies the shard's observable state. @return resource snapshots */
    public synchronized List<ResourceInfo> snapshot() {
        return slots.entrySet().stream().map(entry -> {
            var slot = entry.getValue();
            return new ResourceInfo(nodeId, entry.getKey(), slot.held == null ? null : slot.held.lock,
                    slot.queue.stream().map(Waiting::key).toList(),
                    slot.queue.stream().map(wait -> waitUpdate(entry.getKey(), slot, wait).reply.edge()).toList());
        }).toList();
    }

    /** Discards all leases and waits at an IPC session boundary. */
    public synchronized void invalidate() { slots.clear(); phases.clear(); }

    private void requireOwner(Slot slot, LockRequest request) {
        if (slot == null || slot.held == null || !slot.held.lock.owner().equals(request.key())
                || slot.held.lock.fencingToken() != request.token() || clock.getAsLong() >= slot.held.deadline)
            throw new IllegalStateException("Stale fencing token or expired lease for " + request.resourceId());
    }

    private Held held(String resource, AttemptKey key, long nextToken) {
        return new Held(new ResourceLock(resource, key, nextToken, System.currentTimeMillis() + lease),
                clock.getAsLong() + lease * 1_000_000);
    }

    private Update grant(Slot slot, String resource, AttemptKey key, UUID id) {
        slot.held = held(resource, key, ++token);
        return new Update(id, key, new LockReply(slot.held.lock, null), false);
    }

    private Update waitUpdate(String resource, Slot slot, Waiting wait) {
        return new Update(wait.requestId, wait.key,
                new LockReply(null, new WaitEdge(wait.key, slot.held.lock.owner(), resource, wait.generation)), false);
    }

    private List<Update> advance(String resource, Slot slot) {
        slot.held = null;
        Waiting next = slot.queue.poll();
        if (next == null) return List.of();
        List<Update> updates = new ArrayList<>();
        updates.add(grant(slot, resource, next.key, next.requestId));
        var old = List.copyOf(slot.queue);
        slot.queue.clear();
        for (Waiting queued : old) {
            Waiting revised = new Waiting(queued.requestId, queued.key, ++generation);
            slot.queue.add(revised);
            updates.add(waitUpdate(resource, slot, revised));
        }
        return updates;
    }
}
