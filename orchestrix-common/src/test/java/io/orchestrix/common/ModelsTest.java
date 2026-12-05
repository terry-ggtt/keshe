package io.orchestrix.common;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static io.orchestrix.common.Models.*;
import static io.orchestrix.common.Protocol.*;

class ModelsTest {
    @Test void protocolIdsAreUniqueAndStable() {
        assertEquals(40, HEADER_SIZE);
        assertEquals(Type.DEADLOCK_PROBE, Type.from(30));
        assertEquals(Type.values().length, Arrays.stream(Type.values()).map(t -> t.code).distinct().count());
        assertThrows(IllegalArgumentException.class, () -> Type.from(3000));
    }

    @Test void taskDefaultsAndIpcCorrelationRoundTrip() {
        var task = new TaskDefinition("S", null, TaskType.SLEEP, null, 0, 0, 0, 0, null, null);
        assertEquals(30_000, task.timeout());
        assertEquals(List.of(), task.dependencies());
        var message = MessageEnvelope.send(Type.TASK_DISPATCH, HUB, "Worker-1", task);
        var copy = Json.decode(Json.encode(message), MessageEnvelope.class);
        assertEquals(task, Json.read(copy.route().body(), TaskDefinition.class));
        var response = copy.reply(Type.TASK_ACCEPTED, true);
        assertEquals(message.requestId(), response.requestId());
        assertEquals(HUB, response.route().target());
        assertEquals(RESPONSE, response.flags());
    }

    @Test void numericResourcesAlternateAndDynamicRoutingIsStable() {
        assertEquals("ResourceNode-A", ResourceRouting.node("R1", 2));
        assertEquals("ResourceNode-B", ResourceRouting.node("R2", 2));
        assertEquals(ResourceRouting.node("custom", 2), ResourceRouting.node("custom", 2));
    }

    @Test void trailingJsonIsRejected() { assertThrows(IllegalArgumentException.class, () -> Json.decode("true false", Boolean.class)); }
}
