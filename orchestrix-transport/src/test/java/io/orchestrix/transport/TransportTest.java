package io.orchestrix.transport;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import static io.orchestrix.common.Protocol.*;
import static org.junit.jupiter.api.Assertions.*;

class TransportTest {
    private final MessageEnvelope sample = MessageEnvelope.send(Type.HEARTBEAT, "Worker-1", HUB, "负载").sequenced(1);

    @Test void packetFragmentsAndConcatenatedFramesRoundTrip() throws Exception {
        ByteBuffer first = FrameEncoder.encode(sample, 1024);
        ByteBuffer second = FrameEncoder.encode(sample.sequenced(2), 1024);
        var decoder = new FrameDecoder(1024);
        List<MessageEnvelope> decoded = new ArrayList<>();
        while (first.remaining() > 8) decoder.accept(ByteBuffer.wrap(new byte[]{first.get()}), decoded::add);
        assertTrue(decoded.isEmpty());
        decoder.accept(ByteBuffer.allocate(first.remaining() + second.remaining()).put(first).put(second).flip(), decoded::add);
        assertEquals(List.of(sample, sample.sequenced(2)), decoded);
    }

    @Test void rejectsHeaderCrcAndLengthErrors() {
        for (int offset : new int[]{0, 4, 5, 7, 32, 36}) {
            ByteBuffer bad = FrameEncoder.encode(sample, 1024);
            bad.put(offset, (byte) 127);
            assertThrows(IOException.class, () -> new FrameDecoder(1024).accept(bad, failFrame -> fail()));
        }
        assertThrows(IllegalArgumentException.class, () -> FrameEncoder.encode(sample, 10));
        ByteBuffer tooBig = FrameEncoder.encode(sample, 1024);
        assertThrows(IOException.class, () -> new FrameDecoder(10).accept(tooBig, failFrame -> fail()));
    }

    @Test void rejectsMalformedJsonWithCorrectCrc() {
        byte[] bytes = "invalid".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(bytes);
        ByteBuffer original = FrameEncoder.encode(sample, 1024);
        original.limit(32);
        var bad = ByteBuffer.allocate(40 + bytes.length).put(original).putInt(bytes.length).putInt((int) crc.getValue()).put(bytes).flip();
        assertThrows(IOException.class, () -> new FrameDecoder(1024).accept(bad, frame -> fail()));
    }

    @Test void liveClientsReplyAndReconnect() throws Exception {
        var joined = new LinkedBlockingQueue<NioReactor.Connection>();
        var disconnected = new CountDownLatch(1);
        var serverListener = new NioReactor.Listener() {
            @Override public void connected(NioReactor.Connection connection) {}
            @Override public void received(NioReactor.Connection connection, MessageEnvelope request) {
                connection.send(request.reply(Type.HEARTBEAT_ACK, request.route().body()));
            }
            @Override public void disconnected(NioReactor.Connection connection, String reason) { disconnected.countDown(); }
        };
        var clientListener = new NioReactor.Listener() {
            @Override public void connected(NioReactor.Connection connection) { joined.add(connection); }
            @Override public void received(NioReactor.Connection connection, MessageEnvelope request) {}
            @Override public void disconnected(NioReactor.Connection connection, String reason) {}
        };
        try (var server = new NioReactor(new InetSocketAddress("127.0.0.1", 0), true, 1024, serverListener);
             var client1 = new NioReactor(new InetSocketAddress("127.0.0.1", server.port()), false, 1024, clientListener);
             var client2 = new NioReactor(new InetSocketAddress("127.0.0.1", server.port()), false, 1024, clientListener)) {
            var first = joined.poll(4, TimeUnit.SECONDS);
            var second = joined.poll(4, TimeUnit.SECONDS);
            assertNotNull(first); assertNotNull(second); assertNotSame(first, second);
            var stop = first.request(sample, 3000);
            var normal = second.request(MessageEnvelope.send(Type.HEARTBEAT, "Worker-2", HUB, true), 3000);
            assertEquals(sample.requestId(), stop.get(4, TimeUnit.SECONDS).requestId());
            assertTrue(normal.get(4, TimeUnit.SECONDS).route().body().asBoolean());
            first.disconnect("test disconnect");
            assertTrue(disconnected.await(4, TimeUnit.SECONDS));
            var reconnected = joined.poll(4, TimeUnit.SECONDS);
            assertNotNull(reconnected);
            assertNotSame(first, reconnected);
        }
    }
}
