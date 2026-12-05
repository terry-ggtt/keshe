package io.orchestrix.transport;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.*;
import io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.*;

public final class NodeLink implements NioReactor.Listener, AutoCloseable {
    public interface Handler {
        void message(MessageEnvelope message);
        void disconnected();
        int running();
    }

    private final String id;
    private final Registration registration;
    private final Handler handler;
    private final NioReactor reactor;
    private final ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor();
    private volatile NioReactor.Connection connection;
    private volatile boolean registered;
    private final CountDownLatch done = new CountDownLatch(1);

    /** Connects a child process and sends regular health reports. @param id node identity @param address coordinator @param role node role @param capacity slots @param interval heartbeat milliseconds @param limit frame limit @param handler node callbacks */
    public NodeLink(String id, InetSocketAddress address, Role role, int capacity, long interval, int limit, Handler handler) throws IOException {
        this.id = id;
        this.handler = handler;
        registration = new Registration(role, ProcessHandle.current().pid(), capacity);
        reactor = new NioReactor(address, false, limit, this);
        heartbeat.scheduleWithFixedDelay(this::heartbeat, interval, interval, TimeUnit.MILLISECONDS);
    }

    @Override public void connected(NioReactor.Connection peer) {
        connection = peer;
        peer.send(MessageEnvelope.send(Type.REGISTER, id, HUB, registration));
    }

    @Override public void received(NioReactor.Connection peer, MessageEnvelope message) {
        if (!id.equals(message.route().target())) return;
        if (message.type() == Type.REGISTER_ACK) registered = true;
        else if (message.type() == Type.NODE_SHUTDOWN && HUB.equals(message.route().source())) {
            registered = false;
            handler.disconnected();
            peer.send(message.reply(Type.NODE_STOPPED, true));
            heartbeat.schedule(done::countDown, 120, TimeUnit.MILLISECONDS);
        } else if (registered) handler.message(message);
    }

    @Override public void disconnected(NioReactor.Connection peer, String reason) {
        if (connection == peer) { connection = null; registered = false; handler.disconnected(); }
    }

    private void heartbeat() {
        var peer = connection;
        if (registered && peer != null) {
            var body = io.orchestrix.common.Json.object().put("running", handler.running())
                    .put("cpuMillis", ProcessHandle.current().info().totalCpuDuration().map(java.time.Duration::toMillis).orElse(-1L));
            peer.request(MessageEnvelope.send(Type.HEARTBEAT, id, HUB, body), 4000)
                    .whenComplete((response, error) -> { if (error != null) peer.disconnect("Heartbeat unacknowledged"); });
        }
    }

    /** Sends an event over the current registration. @param type message kind @param target peer @param body event payload @return delivery queued */
    public boolean send(Type type, String target, Object body) { return send(MessageEnvelope.send(type, id, target, body)); }

    /** Sends a prebuilt response or event. @param message envelope @return delivery queued */
    public boolean send(MessageEnvelope message) {
        var peer = connection;
        return registered && peer != null && peer.send(message);
    }

    /** Requests a response from a logical peer. @param type kind @param target peer @param body payload @param timeout wait limit @return correlated response */
    public CompletableFuture<MessageEnvelope> request(Type type, String target, Object body, long timeout) {
        var peer = connection;
        if (!registered || peer == null) return CompletableFuture.failedFuture(new IOException("Node is offline"));
        return peer.request(MessageEnvelope.send(type, id, target, body), timeout);
    }

    /** Blocks the child main thread until a graceful shutdown arrives. @throws InterruptedException interrupted main thread */
    public void awaitShutdown() throws InterruptedException { done.await(); }

    @Override public void close() { heartbeat.shutdownNow(); reactor.close(); done.countDown(); }
}
