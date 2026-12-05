package io.orchestrix.transport;

import java.nio.*;
import java.util.zip.CRC32;
import io.orchestrix.common.Json;
import static io.orchestrix.common.Protocol.*;

public final class FrameEncoder {
    /** Serializes one big-endian frame. @param message envelope @param limit max payload bytes @return buffer ready to write */
    public static ByteBuffer encode(MessageEnvelope message, int limit) {
        byte[] payload = Json.encode(message.route()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        if (payload.length > limit) throw new IllegalArgumentException("Payload exceeds limit");
        CRC32 crc = new CRC32();
        crc.update(payload);
        return ByteBuffer.allocate(HEADER_SIZE + payload.length).putInt(MAGIC).put((byte) VERSION)
                .putShort((short) message.type().code).put(message.flags())
                .putLong(message.requestId().getMostSignificantBits()).putLong(message.requestId().getLeastSignificantBits())
                .putLong(message.sequence()).putInt(payload.length).putInt((int) crc.getValue()).put(payload).flip();
    }
}
