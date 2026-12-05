package io.orchestrix.common;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

public final class Protocol {
    public static final int MAGIC = 0x4f525458;
    public static final int VERSION = 1;
    public static final int HEADER_SIZE = 40;
    public static final int DEFAULT_MAX_PAYLOAD = 8 * 1024 * 1024;
    public static final String HUB = "Coordinator";
    public static final byte RESPONSE = 1;

    public enum Type {
        REGISTER(1), REGISTER_ACK(2), HEARTBEAT(3), HEARTBEAT_ACK(4), NODE_SHUTDOWN(5), NODE_STOPPED(6),
        TASK_DISPATCH(10), TASK_ACCEPTED(11), TASK_STARTED(12), TASK_PROGRESS(13), TASK_RESULT(14),
        TASK_FAILED(15), TASK_CANCEL(16), TASK_CANCELLED(17), TASK_RETRY(18), BARRIER(19),
        LOCK_ACQUIRE(20), LOCK_GRANTED(21), LOCK_WAIT(22), LOCK_RELEASE(23), LOCK_RELEASE_ALL(24),
        LOCK_RENEW(25), LOCK_REVOKED(26), LOCK_VALIDATE(27), LOCK_SNAPSHOT(28), LOCK_USE(29),
        DEADLOCK_PROBE(30), DEADLOCK_DETECTED(31), DEADLOCK_RESOLVE(32), DEADLOCK_RESOLVED(33),
        DETECT(34), ERROR(99);

        public final int code;
        Type(int code) { this.code = code; }

        /** Resolves a stable wire code. @param code numeric wire value @return known type */
        public static Type from(int code) {
            return Arrays.stream(values()).filter(type -> type.code == code).findFirst()
                    .orElseThrow(() -> new IllegalArgumentException("Unknown message type " + code));
        }
    }

    public record Route(String source, String target, JsonNode body) {}

    public record MessageEnvelope(Type type, byte flags, UUID requestId, long sequence, Route route) {
        /** Creates an event or request. @param type message kind @param source sender @param target destination @param body payload @return outbound envelope */
        public static MessageEnvelope send(Type type, String source, String target, Object body) {
            return new MessageEnvelope(type, (byte) 0, UUID.randomUUID(), 0, new Route(source, target, Json.tree(body)));
        }

        /** Preserves correlation while reversing direction. @param type response kind @param body payload @return response envelope */
        public MessageEnvelope reply(Type type, Object body) {
            return new MessageEnvelope(type, RESPONSE, requestId, 0,
                    new Route(route.target, route.source, Json.tree(body)));
        }

        /** Assigns the sequence for the outgoing connection. @param number connection-local sequence @return sequenced envelope */
        public MessageEnvelope sequenced(long number) {
            return new MessageEnvelope(type, flags, requestId, number, route);
        }
    }
}
