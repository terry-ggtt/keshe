package io.orchestrix.resource;

import java.util.*;
import static io.orchestrix.common.Models.*;

/** Executes at the Worker that owns the receiving attempt. */
public final class EdgeChaser {
    private static final long RETENTION = 10_000_000_000L;
    private record Visit(UUID detection, AttemptKey recipient, long generation) {}
    private final Map<UUID, Long> originated = new LinkedHashMap<>();
    private final Map<Visit, Long> visited = new LinkedHashMap<>();

    public record Step(List<Probe> outgoing, List<WaitEdge> cycle) {}

    /** Starts a round from the initiator's local wait set. @param start initiator @param waits local wait edges @return first hops */
    public synchronized List<Probe> start(AttemptKey start, List<WaitEdge> waits) {
        if (waits.isEmpty()) return List.of();
        long now = System.nanoTime();
        originated.values().removeIf(expires -> expires <= now);
        if (originated.size() >= 32768) return List.of();
        UUID id = UUID.randomUUID();
        originated.put(id, now + RETENTION);
        return waits.stream().filter(edge -> edge.waiter().equals(start))
                .map(edge -> new Probe(id, start, List.of(edge), 128)).toList();
    }

    /** Expands the local frontier or reports a return to the initiator. @param probe incoming round @param recipient receiving attempt @param waits current outgoing wait set @param now local monotonic time @return forwarded probes or candidate cycle */
    public synchronized Step receive(Probe probe, AttemptKey recipient, List<WaitEdge> waits, long now) {
        if (probe.path().isEmpty() || probe.path().size() > 128 || probe.hopsRemaining() < 1
                || !probe.path().getLast().owner().equals(recipient) || waits.isEmpty()) return empty();
        visited.values().removeIf(expires -> expires <= now);
        if (visited.size() >= 32_768) return empty();
        if (recipient.equals(probe.initiator())) {
            WaitEdge first = probe.path().getFirst();
            if (originated.getOrDefault(probe.detectionId(), Long.MIN_VALUE) <= now || !waits.contains(first)) return empty();
            var visit = new Visit(probe.detectionId(), recipient, first.generation());
            return visited.putIfAbsent(visit, now + RETENTION) == null ? new Step(List.of(), probe.path()) : empty();
        }
        List<Probe> outgoing = new ArrayList<>();
        for (WaitEdge edge : waits) {
            if (!edge.waiter().equals(recipient)) continue;
            var visit = new Visit(probe.detectionId(), recipient, edge.generation());
            if (visited.putIfAbsent(visit, now + RETENTION) != null) continue;
            List<WaitEdge> path = new ArrayList<>(probe.path());
            path.add(edge);
            outgoing.add(new Probe(probe.detectionId(), probe.initiator(), path, probe.hopsRemaining() - 1));
        }
        return new Step(outgoing, List.of());
    }

    private Step empty() { return new Step(List.of(), List.of()); }
}
