package io.orchestrix.coordinator;

import io.orchestrix.scheduler.Dag;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import java.time.*;
import java.util.*;
import static io.orchestrix.common.Models.*;

@RestController
@RequestMapping("/api/v1")
public final class ApiController {
    private final ControlPlane control;
    private final JdbcStorage store;
    private final Settings config;

    public record ProcessAction(String id) {}
    public record DetectRequest(String runId) {}
    public record ScenarioRunRequest(boolean guided) {}
    public record DetectionConfig(Boolean autoDetect, Boolean autoResolve) {}
    public record Overview(List<WorkerInfo> nodes, List<WorkflowExecution> runs, List<TaskExecution> tasks,
                           List<ResourceInfo> resources, List<DeadlockEvent> deadlocks, Map<String, String> phases,
                           Map<String, ControlPlane.DecisionAudit> decisions,
                           List<EventEnvelope> events, Map<String, Boolean> detection, long cursor,
                           double averageMillis, long completedLastMinute, String websocket) {}

    /** Creates the REST adapter. @param control live control plane @param store durable records @param config runtime settings */
    public ApiController(ControlPlane control, JdbcStorage store, Settings config) {
        this.control = control;
        this.store = store;
        this.config = config;
    }

    @GetMapping("/system/health") public ApiResult<?> health() {
        return ok(Map.of("status", "UP", "pid", ProcessHandle.current().pid(), "ipcPort", control.ipcPort()));
    }

    @GetMapping("/system/overview") public ApiResult<Overview> overview() {
        List<EventEnvelope> events = store.events().list();
        long cursor = events.isEmpty() ? 0 : events.getLast().eventId();
        var tasks = store.tasks().list();
        var finished = tasks.stream().filter(task -> task.status() == TaskStatus.SUCCESS && task.startedAt() != null).toList();
        double average = finished.stream().mapToLong(task -> Duration.between(task.startedAt(), task.finishedAt()).toMillis()).average().orElse(0);
        Instant cutoff = Instant.now().minusSeconds(60);
        var phases = new LinkedHashMap<String, String>();
        control.phases().forEach((key, phase) -> phases.put(key.executionId(), phase.name()));
        return ok(new Overview(control.nodes(), store.runs().list(), tasks, control.resources(), store.deadlocks().list(), phases,
                control.decisions(), events, control.detectionConfig(), cursor, average,
                finished.stream().filter(task -> task.finishedAt().isAfter(cutoff)).count(), config.websocket()));
    }

    @GetMapping("/system/config") public ApiResult<?> config() { return ok(config); }
    @GetMapping("/processes") public ApiResult<?> processes() { return ok(control.nodes()); }
    @PostMapping("/processes/{operation:start|stop|restart|kill}") public ApiResult<?> process(@PathVariable String operation, @RequestBody ProcessAction request) {
        if (request.id() == null) throw new IllegalArgumentException("Process ID is required");
        control.processes().action(request.id(), operation);
        return ok(Map.of("queued", true));
    }

    @GetMapping("/workflows") public ApiResult<?> workflows() { return ok(store.workflows().list()); }
    @GetMapping("/workflows/{id}") public ApiResult<?> workflow(@PathVariable String id) { return ok(requireWorkflow(id)); }
    @PostMapping("/workflows/validate") public ApiResult<?> validate(@RequestBody WorkflowDefinition definition) { return ok(Dag.parse(definition).order()); }
    @PostMapping("/workflows") public ApiResult<?> save(@RequestBody WorkflowDefinition input) {
        var definition = new WorkflowDefinition(input.id() == null || input.id().isBlank() ? UUID.randomUUID().toString() : input.id(),
                input.name() == null || input.name().isBlank() ? "Untitled workflow" : input.name(), input.tasks(), input.scheduling());
        if (!definition.id().matches("[A-Za-z0-9_.-]{1,100}")) throw new IllegalArgumentException("Invalid workflow ID");
        Dag.parse(definition);
        store.workflows().save(definition.id(), definition);
        return ok(definition);
    }

    @PostMapping("/workflows/{id}/run") public ApiResult<?> run(@PathVariable String id) { return ok(control.scheduler().submit(requireWorkflow(id))); }
    @PostMapping("/workflows/{id}/cancel") public ApiResult<?> cancelRun(@PathVariable String id) { control.scheduler().cancelRun(id); return ok(true); }
    @GetMapping("/runs") public ApiResult<?> runs() { return ok(store.runs().list()); }
    @GetMapping("/tasks") public ApiResult<?> tasks(@RequestParam(required = false) String runId) {
        return ok(store.tasks().list().stream().filter(task -> runId == null || runId.equals(task.workflowExecutionId())).toList());
    }
    @GetMapping("/tasks/{id}") public ApiResult<?> task(@PathVariable String id) {
        return ok(store.tasks().find(id).orElseThrow(() -> new NoSuchElementException("Unknown task: " + id)));
    }
    @GetMapping("/tasks/{id}/attempts") public ApiResult<?> attempts(@PathVariable String id) {
        return ok(store.attempts().list().stream().filter(attempt -> id.equals(attempt.key().executionId())).toList());
    }
    @PostMapping("/tasks/{id}/cancel") public ApiResult<?> cancelTask(@PathVariable String id) { control.scheduler().cancelTask(id); return ok(true); }
    @GetMapping("/resources") public ApiResult<?> resources() { return ok(control.resources()); }
    @GetMapping("/resources/locks") public ApiResult<?> locks() {
        return ok(control.resources().stream().map(ResourceInfo::lock).filter(Objects::nonNull).toList());
    }
    @GetMapping("/resources/waiting") public ApiResult<?> waiting() { return ok(control.resources().stream().flatMap(resource -> resource.edges().stream()).toList()); }
    @GetMapping("/deadlocks") public ApiResult<?> deadlocks() { return ok(store.deadlocks().list()); }
    /** Requests live detection. @param request optional target workflow run @return accepted command */
    @PostMapping("/deadlocks/detect") public ApiResult<?> detect(@RequestBody(required = false) DetectRequest request) {
        control.detect(request == null ? null : request.runId());
        return ok(true);
    }
    @PostMapping("/deadlocks/{id}/resolve") public ApiResult<?> resolve(@PathVariable String id) { control.resolve(id); return ok(true); }
    @PostMapping("/deadlocks/config") public ApiResult<?> detection(@RequestBody DetectionConfig config) {
        control.detectionConfig(config.autoDetect(), config.autoResolve());
        return ok(control.detectionConfig());
    }
    @GetMapping("/scenarios") public ApiResult<?> scenarios() { return ok(Scenarios.list()); }
    /** Starts a scenario through its normal or guided path. @param id scenario ID @param request optional run mode @return accepted run */
    @PostMapping("/scenarios/{id}/run") public ApiResult<?> scenario(@PathVariable String id,
            @RequestBody(required = false) ScenarioRunRequest request) {
        var scenario = Scenarios.list().stream().filter(entry -> entry.id().equals(id)).findFirst()
                .orElseThrow(() -> new NoSuchElementException("Unknown scenario: " + id));
        boolean guided = request != null && request.guided();
        var executionDefinition = guided ? Scenarios.forPresentation(scenario) : scenario.definition();
        store.workflows().save(scenario.definition().id(), scenario.definition());
        return ok(control.scheduler().submit(executionDefinition, guided));
    }
    /** Lets all participants issue the second lock request. @param runId active guided run @return accepted command */
    @PostMapping("/scenarios/runs/{runId}/advance") public ApiResult<?> advance(@PathVariable String runId) {
        control.advancePresentation(runId);
        return ok(true);
    }

    @PostMapping("/scenarios/reset") public ApiResult<?> reset() { control.scheduler().cancelAll(); return ok(true); }

    @GetMapping("/events") public ApiResult<?> events(@RequestParam(required = false) Long after, @RequestParam(defaultValue = "500") int limit) {
        return ok(after == null ? store.events().list() : store.events().after(after, Math.clamp(limit, 1, 1000)));
    }

    private WorkflowDefinition requireWorkflow(String id) {
        return store.workflows().find(id).orElseThrow(() -> new NoSuchElementException("Unknown workflow: " + id));
    }

    private <T> ApiResult<T> ok(T data) { return new ApiResult<>(true, data, null); }

    @ExceptionHandler(NoSuchElementException.class) public ResponseEntity<ApiResult<?>> missing(NoSuchElementException exception) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new ApiResult<>(false, null, exception.getMessage()));
    }

    @ExceptionHandler({IllegalArgumentException.class, org.springframework.http.converter.HttpMessageNotReadableException.class,
            org.springframework.web.bind.ServletRequestBindingException.class, org.springframework.web.method.annotation.MethodArgumentTypeMismatchException.class})
    public ResponseEntity<ApiResult<?>> invalid(Exception exception) {
        return ResponseEntity.badRequest().body(new ApiResult<>(false, null, exception.getMessage()));
    }
}
