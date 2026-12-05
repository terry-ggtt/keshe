package io.orchestrix.coordinator;

import io.orchestrix.common.Json;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import java.net.URI;
import java.net.http.*;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.*;
import static io.orchestrix.common.Models.*;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class CoordinatorTest {
    @Autowired JdbcStorage store;
    @Autowired EventStream events;
    @LocalServerPort int port;
    private final HttpClient client = HttpClient.newHttpClient();

    @Test void healthAndApiErrorsAreStructured() throws Exception {
        var response=get("/api/v1/system/health");
        assertEquals(200,response.statusCode());
        assertTrue(response.body().contains("\"UP\""));
        var unknown=get("/api/v1/workflows/missing");
        assertEquals(404,unknown.statusCode());
        assertTrue(unknown.body().contains("\"ok\":false"));
        var request=HttpRequest.newBuilder(uri("/api/v1/workflows/validate")).header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"tasks\":[]}")).build();
        var invalid=client.send(request,HttpResponse.BodyHandlers.ofString());
        assertEquals(400,invalid.statusCode());
        assertTrue(invalid.body().contains("must contain"));
    }

    @Test void databaseTransactionsRoundTripAndRollBack() {
        var definition=new WorkflowDefinition("persisted","Workflow",List.of(
                new TaskDefinition("A","A",TaskType.SLEEP,List.of(),0,500,0,0,List.of(),Json.object())),Scheduling.FIFO);
        store.workflows().save(definition.id(),definition);
        assertEquals(definition,store.workflows().find("persisted").orElseThrow());
        var run=new WorkflowExecution("tx-run",definition.id(),"RUNNING",Instant.now(),null);
        assertThrows(IllegalStateException.class,()->store.transaction(db->{
            db.runs().save(run.id(),run);
            throw new IllegalStateException("rollback");
        }));
        assertTrue(store.runs().find(run.id()).isEmpty());
        long first=store.nextEpoch(), second=store.nextEpoch();
        assertTrue(second>first);
        var record=new TaskExecution("tx-task",run.id(),definition.id(),"A",2,TaskStatus.SUCCESS,"Worker-1",
                Instant.now(),Instant.now(),Json.tree(42),null);
        store.tasks().save(record.executionId(),record);
        assertEquals(record,store.tasks().find(record.executionId()).orElseThrow());
    }

    @Test void websocketDeliversPersistedRealEvents() throws Exception {
        var received=new CompletableFuture<String>();
        var socket=client.newWebSocketBuilder().buildAsync(URI.create("ws://127.0.0.1:"+port+"/ws/events"),new WebSocket.Listener(){
            private final StringBuilder frame=new StringBuilder();
            @Override public void onOpen(WebSocket webSocket){webSocket.request(1);}
            @Override public CompletionStage<?> onText(WebSocket webSocket,CharSequence data,boolean last){
                frame.append(data);
                if(last) received.complete(frame.toString());
                webSocket.request(1);
                return null;
            }
        }).get(5,TimeUnit.SECONDS);
        try {
            events.publish("TEST_UP","Coordinator","Client",null,null,42);
            var event=Json.decode(received.get(5,TimeUnit.SECONDS),EventEnvelope.class);
            assertEquals("TEST_UP",event.eventType());
            assertEquals(event,store.events().find(Long.toString(event.eventId())).orElseThrow());
        } finally { socket.abort(); }
    }

    @Test void chaosKillEndpointAndScenariosExposeDefenseCapabilities() throws Exception {
        var scenarios=get("/api/v1/scenarios");
        assertEquals(200,scenarios.statusCode());
        assertTrue(scenarios.body().contains("\"failover\""));
        var killUnknown=client.send(HttpRequest.newBuilder(uri("/api/v1/processes/kill"))
                .header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"Missing-Node\"}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(404,killUnknown.statusCode());
        var killValid=client.send(HttpRequest.newBuilder(uri("/api/v1/processes/kill"))
                .header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"id\":\"Worker-1\"}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200,killValid.statusCode());
        var overview=get("/api/v1/system/overview");
        assertEquals(200,overview.statusCode());
        assertTrue(overview.body().contains("\"decisions\""));
    }

    private URI uri(String path){return URI.create("http://127.0.0.1:"+port+path);}
    private HttpResponse<String> get(String path) throws Exception{
        return client.send(HttpRequest.newBuilder(uri(path)).GET().build(),HttpResponse.BodyHandlers.ofString());
    }
}
