package io.orchestrix.transport;

import java.io.IOException;
import java.net.*;
import java.nio.*;
import java.nio.channels.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static io.orchestrix.common.Protocol.*;

public final class NioReactor implements AutoCloseable {
    public interface Listener {
        void connected(Connection connection);
        void received(Connection connection, MessageEnvelope message);
        void disconnected(Connection connection, String reason);
    }

    private final Selector selector;
    private final ExecutorService business;
    private final ScheduledExecutorService deadlines = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("ipc-requests").factory());
    private final Listener listener;
    private final int maxPayload;
    private final BlockingQueue<Runnable> commands = new ArrayBlockingQueue<>(4096);
    private final AtomicBoolean open = new AtomicBoolean(true);
    private final Thread io;
    private final InetSocketAddress remote;
    private volatile Connection client;
    private long retryAt;
    private final int port;

    /** Starts a server or reconnecting client. @param address bind or remote address @param server true to listen @param limit frame limit @param listener ordered business callbacks @throws IOException bind failure */
    public NioReactor(InetSocketAddress address, boolean server, int limit, Listener listener) throws IOException {
        this.listener = listener;
        maxPayload = limit;
        selector = Selector.open();
        remote = server ? null : address;
        if (server) {
            ServerSocketChannel endpoint = ServerSocketChannel.open();
            try {
                endpoint.configureBlocking(false);
                endpoint.bind(address);
                endpoint.register(selector, SelectionKey.OP_ACCEPT);
                port = ((InetSocketAddress) endpoint.getLocalAddress()).getPort();
            } catch (IOException e) { endpoint.close(); selector.close(); throw e; }
        } else port = -1;
        business = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4096),
                Thread.ofPlatform().daemon().name("ipc-business").factory());
        io = Thread.ofPlatform().daemon().name("ipc-selector").start(this::loop);
    }

    /** Returns the listening port. @return assigned port for a server */
    public int port() { return port; }

    public final class Connection {
        private final SocketChannel channel;
        private final SelectionKey key;
        private final ByteBuffer input = ByteBuffer.allocateDirect(64 * 1024);
        private final FrameDecoder decoder = new FrameDecoder(maxPayload);
        private final ArrayDeque<ByteBuffer> writes = new ArrayDeque<>();
        private final Map<UUID, Pending> pending = new ConcurrentHashMap<>();
        private volatile boolean connected;
        private volatile String closeReason;
        private long sequence;
        private long receivedSequence;
        private int queuedBytes;

        private Connection(SocketChannel channel, SelectionKey key) { this.channel = channel; this.key = key; }

        /** Indicates socket readiness. @return true while connected */
        public boolean isOpen() { return connected && closeReason == null; }

        /** Queues an outbound frame. @param message frame contents @return false on disconnection or overload */
        public boolean send(MessageEnvelope message) {
            if (!isOpen()) return false;
            if (!commands.offer(() -> enqueue(message))) {
                disconnect("I/O command queue full");
                return false;
            }
            selector.wakeup();
            return true;
        }

        /** Sends a correlated request. @param message request envelope @param timeoutMillis local timeout @return response future */
        public CompletableFuture<MessageEnvelope> request(MessageEnvelope message, long timeoutMillis) {
            CompletableFuture<MessageEnvelope> future = new CompletableFuture<>();
            Pending entry = new Pending(message.route().target(), future);
            if (pending.size() >= 1024 || pending.putIfAbsent(message.requestId(), entry) != null)
                return CompletableFuture.failedFuture(new IOException("Too many or duplicate requests"));
            future.whenComplete((response, error) -> pending.remove(message.requestId(), entry));
            if (!send(message)) future.completeExceptionally(new IOException("Connection unavailable"));
            else {
                try {
                    var deadline = deadlines.schedule(() -> future.completeExceptionally(
                            new TimeoutException(message.type().name())), timeoutMillis, TimeUnit.MILLISECONDS);
                    future.whenComplete((response, error) -> deadline.cancel(false));
                } catch (RejectedExecutionException e) { future.completeExceptionally(e); }
            }
            return future;
        }

        /** Requests a connection close. @param reason failure or lifecycle explanation */
        public void disconnect(String reason) { closeReason = reason; selector.wakeup(); }

        private void enqueue(MessageEnvelope message) {
            if (!isOpen()) return;
            try {
                ByteBuffer frame = FrameEncoder.encode(message.sequenced(++sequence), maxPayload);
                if (writes.size() >= 512 || (long) queuedBytes + frame.remaining() > 16L * 1024 * 1024) {
                    disconnect("Write queue full");
                    return;
                }
                queuedBytes += frame.remaining();
                writes.add(frame);
                key.interestOpsOr(SelectionKey.OP_WRITE);
            } catch (RuntimeException e) { disconnect(e.getMessage()); }
        }

        private void read() throws IOException {
            int count = channel.read(input);
            if (count < 0) throw new IOException("Peer closed");
            input.flip();
            decoder.accept(input, message -> {
                if (message.sequence() != ++receivedSequence) throw new IllegalArgumentException("Invalid sequence");
                callback(this, () -> {
                    Pending entry = pending.get(message.requestId());
                    if ((message.flags() & RESPONSE) != 0 && entry != null &&
                            (entry.source.equals(message.route().source()) ||
                             (message.type() == Type.ERROR && HUB.equals(message.route().source())))) {
                        entry.future.complete(message);
                    } else listener.received(this, message);
                });
            });
            input.compact();
        }

        private void write() throws IOException {
            int budget = 256 * 1024;
            while (!writes.isEmpty() && budget > 0) {
                ByteBuffer frame = writes.peek();
                int count = channel.write(frame);
                queuedBytes -= count;
                budget -= count;
                if (!frame.hasRemaining()) writes.remove();
                if (count == 0) break;
            }
            if (writes.isEmpty()) key.interestOpsAnd(~SelectionKey.OP_WRITE);
        }
    }

    private record Pending(String source, CompletableFuture<MessageEnvelope> future) {}

    private void callback(Connection connection, Runnable action) {
        try {
            business.execute(() -> {
                try { action.run(); }
                catch (RuntimeException e) { connection.disconnect("Business error: " + e.getMessage()); }
            });
        } catch (RejectedExecutionException e) { connection.disconnect("Business queue full"); }
    }

    private void attach(SocketChannel channel, boolean ready) throws IOException {
        try {
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            SelectionKey key = channel.register(selector, ready ? SelectionKey.OP_READ : SelectionKey.OP_CONNECT);
            Connection connection = new Connection(channel, key);
            key.attach(connection);
            if (remote != null) client = connection;
            if (ready) connected(connection);
        } catch (IOException e) { channel.close(); throw e; }
    }

    private void connected(Connection connection) {
        connection.connected = true;
        callback(connection, () -> listener.connected(connection));
    }

    private void drop(Connection connection, String reason) {
        connection.connected = false;
        connection.key.cancel();
        try { connection.channel.close(); } catch (IOException ignored) {}
        if (client == connection) { client = null; retryAt = System.nanoTime() + 400_000_000L; }
        callback(connection, () -> {
            connection.pending.values().forEach(entry -> entry.future.completeExceptionally(new IOException(reason)));
            listener.disconnected(connection, reason);
        });
    }

    private void connect() {
        SocketChannel channel = null;
        try {
            channel = SocketChannel.open();
            channel.configureBlocking(false);
            attach(channel, channel.connect(remote));
        } catch (IOException e) {
            retryAt = System.nanoTime() + 400_000_000L;
            if (channel != null) try { channel.close(); } catch (IOException ignored) {}
        }
    }

    private void loop() {
        try {
            while (open.get()) {
                if (remote != null && client == null && System.nanoTime() >= retryAt) connect();
                for (int i = 0; i < 4096; i++) {
                    Runnable command = commands.poll();
                    if (command == null) break;
                    command.run();
                }
                for (SelectionKey key : selector.keys()) {
                    if (key.isValid() && key.attachment() instanceof Connection connection && connection.closeReason != null)
                        drop(connection, connection.closeReason);
                }
                selector.select(200);
                Iterator<SelectionKey> selected = selector.selectedKeys().iterator();
                while (selected.hasNext()) {
                    SelectionKey key = selected.next();
                    selected.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) {
                        SocketChannel accepted = ((ServerSocketChannel) key.channel()).accept();
                        if (accepted != null) {
                            accepted.configureBlocking(false);
                            attach(accepted, true);
                        }
                        continue;
                    }
                    Connection connection = (Connection) key.attachment();
                    try {
                        if (key.isConnectable() && connection.channel.finishConnect()) {
                            key.interestOps(SelectionKey.OP_READ);
                            connected(connection);
                        }
                        if (key.isReadable()) connection.read();
                        if (key.isWritable()) connection.write();
                    } catch (IOException | RuntimeException e) { drop(connection, e.toString()); }
                }
            }
        } catch (IOException e) { System.err.println("IPC selector: " + e); }
        finally {
            for (SelectionKey key : selector.keys()) {
                if (key.isValid() && key.attachment() instanceof Connection connection) drop(connection, "Reactor stopped");
                try { key.channel().close(); } catch (IOException ignored) {}
            }
            try { selector.close(); } catch (IOException ignored) {}
            business.shutdown();
            deadlines.shutdownNow();
        }
    }

    /** Stops I/O and schedules pending requests to fail. */
    @Override public void close() {
        open.set(false);
        selector.wakeup();
        try { io.join(3000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
