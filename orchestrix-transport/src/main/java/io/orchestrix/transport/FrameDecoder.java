package io.orchestrix.transport;

import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.io.IOException;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.zip.CRC32;
import io.orchestrix.common.Json;
import static io.orchestrix.common.Protocol.*;

public final class FrameDecoder {
    private final int maxPayload;
    private final ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
    private ByteBuffer body;
    private Type type;
    private byte flags;
    private UUID id;
    private long sequence;
    private int checksum;

    /** Creates connection-local parser state. @param maxPayload upper allocation bound */
    public FrameDecoder(int maxPayload) { this.maxPayload = maxPayload; }

    /** Consumes fragments and emits each complete message. @param input received bytes @param sink frame receiver @throws IOException malformed frame */
    public void accept(ByteBuffer input, Consumer<MessageEnvelope> sink) throws IOException {
        while (input.hasRemaining()) {
            if (body == null) {
                transfer(input, header);
                if (header.hasRemaining()) return;
                header.flip();
                if (header.getInt() != MAGIC || Byte.toUnsignedInt(header.get()) != VERSION)
                    throw new IOException("Invalid magic or version");
                try { type = Type.from(Short.toUnsignedInt(header.getShort())); }
                catch (IllegalArgumentException e) { throw new IOException(e.getMessage(), e); }
                flags = header.get();
                if ((flags & ~RESPONSE) != 0) throw new IOException("Invalid flags");
                id = new UUID(header.getLong(), header.getLong());
                sequence = header.getLong();
                int size = header.getInt();
                checksum = header.getInt();
                if (size < 1 || size > maxPayload) throw new IOException("Invalid payload length " + size);
                body = ByteBuffer.allocate(size);
                header.clear();
            }
            transfer(input, body);
            if (body.hasRemaining()) return;
            CRC32 crc = new CRC32();
            crc.update(body.array());
            if ((int) crc.getValue() != checksum) throw new IOException("CRC32 mismatch");
            Route route;
            try {
                route = Json.decode(StandardCharsets.UTF_8.newDecoder().decode(body.flip()).toString(), Route.class);
                if (route == null || route.source() == null || route.target() == null || route.body() == null)
                    throw new IllegalArgumentException("Missing routing fields");
            } catch (Exception e) { throw new IOException("Invalid UTF-8 or JSON envelope", e); }
            body = null;
            sink.accept(new MessageEnvelope(type, flags, id, sequence, route));
        }
    }

    /** Copies the available prefix without changing the source limit. @param from source @param to destination */
    private static void transfer(ByteBuffer from, ByteBuffer to) {
        int previousLimit = from.limit();
        from.limit(from.position() + Math.min(from.remaining(), to.remaining()));
        to.put(from);
        from.limit(previousLimit);
    }
}
