package io.orchestrix.resource;

import io.orchestrix.common.Json;
import io.orchestrix.transport.NodeLink;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.*;

public final class ResourceNode implements NodeLink.Handler, AutoCloseable {
    private final String id;
    private final LockTable table;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final NodeLink link;

    /** Opens a resource shard process. @param id shard name @param address IPC endpoint @param epoch persistent process epoch @param lease lease duration @param heartbeat heartbeat interval @param limit frame limit */
    public ResourceNode(String id, InetSocketAddress address, long epoch, long lease, long heartbeat, int limit) throws Exception {
        this.id = id;
        table = new LockTable(id, lease, epoch, System::nanoTime);
        link = new NodeLink(id, address, Role.RESOURCE, 0, heartbeat, limit, this);
        timer.scheduleWithFixedDelay(this::tick, 100, 100, TimeUnit.MILLISECONDS);
        timer.scheduleWithFixedDelay(this::snapshot, 200, 1000, TimeUnit.MILLISECONDS);
    }

    @Override public synchronized void message(MessageEnvelope message) {
        var body = message.route().body();
        try {
            publish(table.expire());
            switch (message.type()) {
                case LOCK_ACQUIRE -> publish(table.acquire(message.requestId(), Json.read(body, LockRequest.class)));
                case LOCK_RELEASE -> {
                    publish(table.release(Json.read(body, LockRequest.class)));
                    link.send(message.reply(Type.LOCK_RELEASE, body));
                }
                case LOCK_USE, LOCK_RENEW -> link.send(message.reply(message.type(),
                        table.use(Json.read(body, LockRequest.class), message.type() == Type.LOCK_RENEW)));
                case LOCK_RELEASE_ALL -> {
                    var key = body.hasNonNull("key") ? Json.read(body.get("key"), AttemptKey.class) : null;
                    publish(table.cleanup(body.path("worker").asText(), key));
                    link.send(message.reply(Type.LOCK_RELEASE_ALL, true));
                }
                case LOCK_VALIDATE -> link.send(message.reply(Type.LOCK_VALIDATE, table.valid(Json.read(body, WaitEdge.class))));
                default -> { return; }
            }
            if (message.type() != Type.LOCK_VALIDATE && message.type() != Type.LOCK_RENEW && message.type() != Type.LOCK_USE)
                snapshot();
        } catch (RuntimeException e) { link.send(message.reply(Type.ERROR, e.getMessage())); }
    }

    private void publish(List<LockTable.Update> updates) {
        for (var update : updates) {
            var reply = update.reply();
            Type type = update.revoked() ? Type.LOCK_REVOKED : reply.lock() != null ? Type.LOCK_GRANTED : Type.LOCK_WAIT;
            byte flags = type == Type.LOCK_GRANTED ? RESPONSE : 0;
            UUID correlation = update.requestId() == null ? UUID.randomUUID() : update.requestId();
            link.send(new MessageEnvelope(type, flags, correlation, 0, new Route(id, update.target().workerId(), Json.tree(reply))));
        }
    }

    private synchronized void tick() {
        var updates = table.expire();
        if (!updates.isEmpty()) { publish(updates); snapshot(); }
    }

    private synchronized void snapshot() { link.send(Type.LOCK_SNAPSHOT, HUB, table.snapshot()); }

    @Override public synchronized void disconnected() { table.invalidate(); }
    @Override public int running() { return 0; }

    /** Keeps the process alive until shutdown from the coordinator. */
    public void awaitShutdown() throws InterruptedException { link.awaitShutdown(); }

    @Override public void close() { timer.shutdownNow(); link.close(); }
}
