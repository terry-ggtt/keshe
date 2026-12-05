package io.orchestrix.resource;

import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import static io.orchestrix.common.Models.*;
import static org.junit.jupiter.api.Assertions.*;

class LockTableTest {
    private final AtomicLong now = new AtomicLong();
    private final LockTable table = new LockTable("ResourceNode-A", 100, 1, now::get);
    private final AttemptKey a = new AttemptKey("A", 1, "Worker-1");
    private final AttemptKey b = new AttemptKey("B", 1, "Worker-2");
    private final AttemptKey c = new AttemptKey("C", 1, "Worker-3");

    private LockReply acquire(AttemptKey key, String resource) {
        return table.acquire(UUID.randomUUID(), new LockRequest(key, resource, 0)).getFirst().reply();
    }

    @Test void exclusiveQueueIsFifoAndRejectsStaleEdgesAndTokens() {
        var lock = acquire(a, "R1").lock();
        var edgeB = acquire(b, "R1").edge();
        var edgeC = acquire(c, "R1").edge();
        assertTrue(table.valid(edgeB));
        assertTrue(table.valid(edgeC));
        var request = new LockRequest(a, "R1", lock.fencingToken());
        var advance = table.release(request);
        assertEquals(b, advance.getFirst().target());
        assertEquals(b, advance.getLast().reply().edge().owner());
        assertTrue(table.valid(advance.getLast().reply().edge()));
        assertFalse(table.valid(edgeB));
        assertFalse(table.valid(edgeC));
        assertThrows(IllegalStateException.class, () -> table.release(request));
        assertThrows(IllegalStateException.class, () -> acquire(a, "R3"));
        assertTrue(advance.getFirst().reply().lock().fencingToken() > lock.fencingToken());
    }

    @Test void leaseUsesLocalClockAndRenewalDoesNotChangeFencingToken() {
        var lock = acquire(a, "R1").lock();
        var request = new LockRequest(a, "R1", lock.fencingToken());
        assertThrows(IllegalStateException.class, () -> table.use(new LockRequest(b, "R1", lock.fencingToken()), false));
        now.set(85_000_000);
        assertEquals(lock.fencingToken(), table.use(request, true).fencingToken());
        now.set(105_000_000);
        assertTrue(table.expire().isEmpty());
        var edge = acquire(b, "R1").edge();
        now.set(200_000_000);
        assertFalse(table.valid(edge));
        var updates = table.expire();
        assertTrue(updates.getFirst().revoked());
        assertEquals(b, updates.getLast().reply().lock().owner());
        assertThrows(IllegalStateException.class, () -> table.use(request, true));
    }

    @Test void cleanupAndRestartNeverRestoreOldLease() {
        var lock = acquire(a, "R1").lock();
        acquire(b, "R1");
        acquire(c, "R1");
        assertTrue(table.cleanup("Worker-2", b).isEmpty());
        assertEquals(c, table.cleanup("Worker-1", null).getFirst().target());
        table.invalidate();
        var restarted = new LockTable("ResourceNode-A", 100, 2, now::get);
        var next = restarted.acquire(UUID.randomUUID(), new LockRequest(a, "R1", 0)).getFirst().reply().lock();
        assertTrue(next.fencingToken() > lock.fencingToken());
        assertThrows(IllegalStateException.class, () -> restarted.use(new LockRequest(a, "R1", lock.fencingToken()), false));
    }
}
