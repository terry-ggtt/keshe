package io.orchestrix.worker;

import io.orchestrix.resource.ResourceNode;
import java.net.InetSocketAddress;

public final class WorkerMain {
    /** Starts an independent Worker or ResourceNode JVM. @param args role, ID, host, port, slots, shard count, epoch, lease, heartbeat and frame cap */
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress(args[2], Integer.parseInt(args[3]));
        int slots = Integer.parseInt(args[4]);
        int shards = Integer.parseInt(args[5]);
        long epoch = Long.parseLong(args[6]);
        long lease = Long.parseLong(args[7]);
        long heartbeat = Long.parseLong(args[8]);
        int limit = Integer.parseInt(args[9]);
        if (args.length >= 12) watchCoordinator(Long.parseLong(args[10]), java.time.Instant.parse(args[11]));
        if ("RESOURCE".equals(args[0])) {
            try (var node = new ResourceNode(args[1], address, epoch, lease, heartbeat, limit)) { node.awaitShutdown(); }
        } else {
            try (var worker = new WorkerRuntime(args[1], address, slots, shards, lease, heartbeat, limit)) { worker.awaitShutdown(); }
        }
    }

    /** Exits if the owning Coordinator is gone. @param pid parent process identity @param start start instant guarding PID reuse */
    private static void watchCoordinator(long pid, java.time.Instant start) {
        var owner = ProcessHandle.of(pid).filter(handle -> handle.info().startInstant().filter(start::equals).isPresent());
        if (owner.isEmpty()) throw new IllegalStateException("Owning coordinator exited");
        owner.get().onExit().thenRun(() -> System.exit(1));
    }
}