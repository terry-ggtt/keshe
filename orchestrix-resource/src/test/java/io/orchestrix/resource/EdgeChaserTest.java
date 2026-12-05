package io.orchestrix.resource;

import org.junit.jupiter.api.Test;
import java.util.*;
import static io.orchestrix.common.Models.*;
import static org.junit.jupiter.api.Assertions.*;

class EdgeChaserTest {
    @Test void ringsAcrossTwoThreeAndSevenIndependentDetectors() {
        for (int count : new int[]{2,3,7}) {
            var participants = java.util.stream.IntStream.range(0, count)
                    .mapToObj(i -> new AttemptKey("execution-" + i, 1, "Worker-" + i)).toList();
            var edges = java.util.stream.IntStream.range(0, count)
                    .mapToObj(i -> new WaitEdge(participants.get(i), participants.get((i + 1) % count), "R" + i, i + 1)).toList();
            var initiator = new EdgeChaser();
            Probe probe = initiator.start(participants.getFirst(), List.of(edges.getFirst())).getFirst();
            for (int i = 1; i < count; i++)
                probe = new EdgeChaser().receive(probe, participants.get(i), List.of(edges.get(i)), System.nanoTime()).outgoing().getFirst();
            assertEquals(edges, initiator.receive(probe, participants.getFirst(), List.of(edges.getFirst()), System.nanoTime()).cycle());
            assertTrue(initiator.receive(probe, participants.getFirst(), List.of(edges.getFirst()), System.nanoTime()).cycle().isEmpty());
        }
    }

    @Test void staleRoundsChangingEdgesAndUnblockedBranchesStop() {
        var a = new AttemptKey("A", 1, "Worker-1");
        var b = new AttemptKey("B", 1, "Worker-2");
        var c = new AttemptKey("C", 1, "Worker-3");
        var ab = new WaitEdge(a,b,"R2",1);
        var ba = new WaitEdge(b,a,"R1",2);
        var bc = new WaitEdge(b,c,"R3",3);
        var first = new EdgeChaser();
        var second = new EdgeChaser();
        var probe = first.start(a,List.of(ab)).getFirst();
        assertTrue(second.receive(probe,b,List.of(),System.nanoTime()).outgoing().isEmpty());
        var branched = second.receive(probe,b,List.of(ba,bc),System.nanoTime()).outgoing();
        assertEquals(2, branched.size());
        assertTrue(second.receive(probe,b,List.of(ba,bc),System.nanoTime()).outgoing().isEmpty());
        var returning = branched.getFirst();
        assertTrue(first.receive(returning,a,List.of(new WaitEdge(a,b,"R2", 300)),System.nanoTime()).cycle().isEmpty());
        assertTrue(first.receive(returning,a,List.of(ab),System.nanoTime()+11_000_000_000L).cycle().isEmpty());
        assertTrue(second.receive(new Probe(UUID.randomUUID(),a,List.of(ab),0),b,List.of(ba),System.nanoTime()).outgoing().isEmpty());
    }

    @Test void victimSelectionConsidersPriorityLocksTimeAndRetryCost() {
        var a = new AttemptKey("A", 1, "Worker-1");
        var b = new AttemptKey("B", 1, "Worker-2");
        var policy = new VictimPolicy();
        assertEquals(a, policy.choose(List.of(new VictimPolicy.Candidate(b,5,0,0,0), new VictimPolicy.Candidate(a,1,2,10,40))));
        assertEquals(b, policy.choose(List.of(new VictimPolicy.Candidate(b,1,2,10,30), new VictimPolicy.Candidate(a,1,2,10,40))));
    }
}
