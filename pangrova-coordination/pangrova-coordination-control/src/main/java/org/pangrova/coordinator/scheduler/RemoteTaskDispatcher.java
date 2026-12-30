package org.pangrova.coordinator.scheduler;

import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;

import org.pangrova.coordinator.scheduler.contract.ManagedFilePreparationTransport;

import org.pangrova.scheduler.api.exception.CircuitBreakerOpenException;
import org.pangrova.scheduler.api.exception.TaskDispatchException;
import org.pangrova.scheduler.api.enums.ErrorCategory;

import static org.pangrova.common.validation.Preconditions.checkNotNull;
import static org.pangrova.common.validation.Preconditions.checkPort;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.LongSupplier;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.transport.http.client.HttpClientFactory;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.RuntimeFilterBinding;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.protocol.http.TaskAdmitted;
import org.pangrova.protocol.http.TaskShuffleEndpoint;
import org.pangrova.protocol.http.TaskSubmitAck;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.protocol.stage.RetainedStageFileWindow;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.execution.context.TaskDispatchAuthority;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Dispatches tasks to Worker via real HTTP POST /v1/task.
 * Task submissions and acknowledgements use the internal Protobuf transport.
 * Wraps dispatch with CircuitBreaker for fail-fast on repeated Worker failures.
 * Injects W3C trace context into outgoing HTTP headers for distributed tracing.
 * Client side only — no Jetty dependency needed.
 */
public class RemoteTaskDispatcher implements TaskDispatcher, ManagedFilePreparationTransport, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RemoteTaskDispatcher.class);

    /** Circuit breaker service name used as a prefix for per-host breaker keys. */
    private static final String BREAKER_SERVICE = "coordinator-to-worker";

    private static final String INTERNAL_AUTH_HEADER = "X-Internal-Auth";
    private static final int HTTP_OK = 200;
    private static final int HTTP_NO_CONTENT = 204;
    private static final int HTTP_EPOCH_AHEAD = 425;
    private static final int HTTP_SERVICE_UNAVAILABLE = 503;
    private static final long EPOCH_CATCHUP_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(15);
    private static final long EPOCH_CATCHUP_RETRY_MS = 250;

    private final HttpClient httpClient;
    private volatile HttpClient copyTaskTlsClient;
    private final org.pangrova.transport.http.client.ManagedHttpClient managedClient;
    private final CircuitBreakerPolicy circuitBreakerPolicy;
    private final TracingProvider tracingProvider;
    private final String internalAuthSecret;
    private final WorkerTaskControlClient taskControlClient;
    // F-COORD-HA-04: Epoch supplier for zombie fencing. When set, every dispatched
    // task request is stamped with the current coordinator epoch so workers can
    // reject stale-epoch submissions during split-brain windows.
    private volatile java.util.function.UnaryOperator<SubmitTaskRequest> copySourceBinder;
    private volatile LongSupplier controlEpochSupplier;
    private volatile Function<String, ExecutionOwnerIdentity> executionOwnerResolver;
    private volatile Function<org.pangrova.protocol.v2.TaskRequest,
            org.pangrova.protocol.v2.ArtifactStorageAuthority> originalInputResolver;
    private volatile MetaTaskSelectionEmitter metaTaskSelectionEmitter;

    /** Installs explicit mutual-TLS identity and CA for private COPY and remote Shuffle submissions. */
    public void configureCopyTaskTls(ShuffleTlsConfig config) {
        checkNotNull(config, "config must not be null");
        this.copyTaskTlsClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .sslContext(org.pangrova.transport.http.tls.PemMutualTls.context(
                        config.certificateChain(), config.privateKey(), config.rootCa()))
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    public RemoteTaskDispatcher(CircuitBreakerPolicy circuitBreakerPolicy, TracingProvider tracingProvider) {
        this(circuitBreakerPolicy, tracingProvider, null);
    }

    /** Creates a dispatcher that owns its HTTP client and applies internal authentication. */
    public RemoteTaskDispatcher(
            CircuitBreakerPolicy circuitBreakerPolicy,
            TracingProvider tracingProvider,
            String internalAuthSecret) {
        org.pangrova.transport.http.client.ManagedHttpClient managed = HttpClientFactory.createDefault();
        this.managedClient = managed;
        this.httpClient = managed.httpClient();
        this.circuitBreakerPolicy = checkNotNull(circuitBreakerPolicy, "circuitBreakerPolicy must not be null");
        this.tracingProvider = checkNotNull(tracingProvider, "tracingProvider must not be null");
        this.internalAuthSecret = internalAuthSecret;
        this.taskControlClient = new WorkerTaskControlClient(
                httpClient, tracingProvider, internalAuthSecret);
    }

    public RemoteTaskDispatcher(HttpClient httpClient, CircuitBreakerPolicy circuitBreakerPolicy,
                              TracingProvider tracingProvider) {
        this(httpClient, circuitBreakerPolicy, tracingProvider, null);
    }

    /** Creates a dispatcher around a caller-owned HTTP client. */
    public RemoteTaskDispatcher(
            HttpClient httpClient,
            CircuitBreakerPolicy circuitBreakerPolicy,
            TracingProvider tracingProvider,
            String internalAuthSecret) {
        this.httpClient = checkNotNull(httpClient, "httpClient must not be null");
        this.managedClient = null; // externally provided — caller owns lifecycle
        this.circuitBreakerPolicy = checkNotNull(circuitBreakerPolicy, "circuitBreakerPolicy must not be null");
        this.tracingProvider = checkNotNull(tracingProvider, "tracingProvider must not be null");
        this.internalAuthSecret = internalAuthSecret;
        this.taskControlClient = new WorkerTaskControlClient(
                httpClient, tracingProvider, internalAuthSecret);
    }

    /**
     * Shuts down the managed HTTP client thread pool if this dispatcher owns it.
     * No-op if the HttpClient was externally provided.
     *
     * <p>R10.1: Ensures the {@link HttpClientFactory}-created executor is shut down,
     * preventing lingering daemon threads after dispatcher close.</p>
     */
    @Override
    public void close() {
        if (managedClient != null) {
            managedClient.close();
            LOG.info("event=remote_task_dispatcher_closed reason=managed_client_shutdown");
        } else {
            LOG.debug("event=remote_task_dispatcher_close_skip reason=externally_provided_client");
        }
    }

    /**
     * F-COORD-HA-04: Stamps the request with the current coordinator epoch for
     * zombie fencing. Workers can reject submissions from stale-epoch coordinators.
     */
    @Override
    public SubmitTaskRequest bindControlIdentity(SubmitTaskRequest request) {
        return TaskDispatchAuthority.bind(request, controlEpochSupplier, executionOwnerResolver, originalInputResolver);
    }

    /** Exact private producer storage authority, resolved only for an unfrozen original allocation. */
    public void setOriginalInputStorageResolver(Function<org.pangrova.protocol.v2.TaskRequest,
            org.pangrova.protocol.v2.ArtifactStorageAuthority> resolver) {
        originalInputResolver = checkNotNull(resolver, "originalInputResolver");
    }

    private volatile java.util.function.Supplier<java.util.List<WorkerInfo>> recoveryWorkers;

    /** Supplies current physical Worker destinations for recovering an original admission domain. */
    public void setRecoveryWorkers(java.util.function.Supplier<java.util.List<WorkerInfo>> workers) {
        recoveryWorkers = checkNotNull(workers, "recoveryWorkers");
    }

    /** Composition-root wiring for durable frozen COPY source authority. */
    public void setCopySourceBinder(java.util.function.UnaryOperator<SubmitTaskRequest> binder) {
        copySourceBinder = checkNotNull(binder, "copySourceBinder");
    }

    @Override
    public SubmitTaskRequest bindSourceInput(SubmitTaskRequest request) {
        var binder = copySourceBinder;
        boolean needsInput = request.copySourceRead() == null && request.taskRequest().getSplitsList().stream()
                .anyMatch(split -> "copy".equals(split.getConnectorId()));
        if (needsInput && binder == null) {
            throw new IllegalStateException("COPY frozen source admission is not wired");
        }
        return needsInput ? binder.apply(request) : request;
    }

    @Override
    public boolean qualifyCompactionStage(SubmitTaskRequest request, WorkerInfo worker) {
        if (request.taskRequest().getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE
                || request.copySourceRead() != null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return false;
        }
        try {
            var stamped = bindControlIdentity(bindWorkerIdentity(request, worker));
            if (!stamped.taskRequest().equals(request.taskRequest())) return false;
            verifyControlIdentityStillCurrent(stamped, worker);
            byte[] body = stamped.canonicalBytes();
            if (body.length > org.pangrova.protocol.maintenance.CompactionStageCodec.MAX_CANONICAL_REQUEST_BYTES) {
                return false;
            }
            long remaining = stamped.taskRequest().getDeadlineEpochMs() - System.currentTimeMillis();
            if (remaining <= 0) return false;
            var builder = HttpRequest.newBuilder(URI.create(taskUrl(stamped, worker) + "/compaction-preflight"))
                    .header("Content-Type", SubmitTaskRequest.MEDIA_TYPE)
                    .timeout(Duration.ofMillis(Math.min(remaining, 1000)))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body));
            injectTraceContext(builder);
            injectInternalAuth(builder);
            var qualified = httpClient.send(builder.build(), HttpResponse.BodyHandlers.discarding());
            verifyControlIdentityStillCurrent(stamped, worker);
            return qualified.statusCode() == HTTP_NO_CONTENT;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        } catch (IOException | RuntimeException unavailable) {
            return false;
        }
    }

    @Override
    public DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker) {
        return sendTask(request, worker, false);
    }

    @Override
    public DispatchResult dispatchBound(SubmitTaskRequest request, WorkerInfo worker) {
        return sendTask(request, worker, true);
    }

    private DispatchResult sendTask(SubmitTaskRequest request, WorkerInfo worker, boolean alreadyBound) {
        checkNotNull(request, "request must not be null");
        checkNotNull(worker, "worker must not be null");

        String breakerKey = breakerKey(worker.host());
        if (!circuitBreakerPolicy.allowRequest(breakerKey)) {
            throw new CircuitBreakerOpenException(worker.host());
        }

        try {
            var stamped = alreadyBound ? request
                    : bindSourceInput(bindControlIdentity(bindWorkerIdentity(request, worker)));
            DispatchResult result = doDispatch(stamped, worker);
            circuitBreakerPolicy.recordSuccess(breakerKey);
            return result;
        } catch (Exception e) {
            TaskDispatchException classified = classifyAndWrap(e, worker.host());
            settleCircuitBreaker(breakerKey, classified);
            throw classified;
        }
    }

    private DispatchResult doDispatch(SubmitTaskRequest stamped, WorkerInfo worker) {
        requirePrivateTaskTransport(stamped, worker);
        byte[] body = null;
        long deadline = System.nanoTime() + EPOCH_CATCHUP_TIMEOUT_NANOS;
        for (boolean epochRetry = false; ; epochRetry = true) {
            verifyControlIdentityStillCurrent(stamped, worker);
            if (body == null) {
                body = selectedBody(stamped, worker);
            }
            HttpResponse<byte[]> response = sendPost(stamped, worker, body, deadline, epochRetry);
            if (response.statusCode() != HTTP_EPOCH_AHEAD) {
                return handleResponse(worker, response, stamped);
            }
            if (System.nanoTime() >= deadline) {
                throw epochCatchupExpired(worker);
            }
            try {
                CompletableFuture.runAsync(() -> { }, CompletableFuture.delayedExecutor(
                        EPOCH_CATCHUP_RETRY_MS, TimeUnit.MILLISECONDS)).get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new PangrovaException(PangrovaErrorCode.COORDINATOR_DISPATCH_INTERRUPTED,
                        "Epoch catch-up interrupted for worker " + worker.host(), e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("Epoch catch-up retry scheduling failed", e.getCause());
            }
        }
    }

    private void verifyControlIdentityStillCurrent(
            SubmitTaskRequest stamped, WorkerInfo worker) {
        var attempt = stamped.taskRequest().getAttempt();
        LongSupplier epochSupplier = controlEpochSupplier;
        if (epochSupplier != null && epochSupplier.getAsLong() != attempt.getControlEpoch()) {
            throw new TaskDispatchException(ErrorCategory.CONTROL_FENCED, worker.host(),
                    "Control epoch changed while dispatching task " + attempt.getTaskId());
        }
        Function<String, ExecutionOwnerIdentity> ownerResolver = executionOwnerResolver;
        if (ownerResolver != null) {
            ExecutionOwnerIdentity current = ownerResolver.apply(attempt.getQueryOrJobId());
            ExecutionOwnerIdentity stampedOwner = attempt.hasExecutionOwner()
                    ? ExecutionOwnerIdentity.from(attempt.getExecutionOwner()) : null;
            if (!java.util.Objects.equals(current, stampedOwner)) {
                throw new TaskDispatchException(ErrorCategory.CONTROL_FENCED, worker.host(),
                        "Execution owner changed while dispatching task " + attempt.getTaskId());
            }
        }
    }

    private static TaskDispatchException epochCatchupExpired(WorkerInfo worker) {
        return new TaskDispatchException(ErrorCategory.CONTROL_FENCED, worker.host(),
                "Worker did not observe the coordinator epoch before dispatch deadline");
    }

    static Duration dispatchRequestTimeout(long remainingNanos, boolean epochRetry, WorkerInfo worker) {
        // Keep one retry interval for the HTTP exchange after an explicit pre-admission rejection.
        long minimum = epochRetry ? TimeUnit.MILLISECONDS.toNanos(EPOCH_CATCHUP_RETRY_MS) : 0L;
        if (remainingNanos <= minimum) {
            throw epochCatchupExpired(worker);
        }
        return Duration.ofNanos(remainingNanos);
    }

    /**
     * F-COORD-HA-04: Sets the epoch supplier for coordinator zombie fencing.
     * Called during HA bootstrap to inject the HA service's epoch accessor.
     */
    public void setControlEpochSupplier(LongSupplier supplier) {
        this.controlEpochSupplier = checkNotNull(supplier, "supplier must not be null");
    }

    /** Installs the query/job execution-anchor resolver used at task admission. */
    public void setExecutionOwnerResolver(
            Function<String, ExecutionOwnerIdentity> resolver) {
        this.executionOwnerResolver = checkNotNull(resolver, "resolver must not be null");
    }

    /** Installs the exact Meta task-selection emission required before Worker dispatch. */
    public void setMetaTaskSelectionEmitter(MetaTaskSelectionEmitter emitter) {
        if (metaTaskSelectionEmitter != null) {
            throw new IllegalStateException("Meta task-selection emitter is already installed");
        }
        metaTaskSelectionEmitter = checkNotNull(emitter, "emitter must not be null");
    }

    private HttpResponse<byte[]> sendPost(SubmitTaskRequest request, WorkerInfo worker,
                                          byte[] body, long deadline, boolean epochRetry) {
        try {
            return taskClient(request).send(buildSubmitRequest(request, worker, body, deadline, epochRetry),
                    HttpResponse.BodyHandlers.ofByteArray());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PangrovaException(PangrovaErrorCode.COORDINATOR_DISPATCH_INTERRUPTED,
                    "Task dispatch interrupted for worker " + worker.host(), e);
        } catch (HttpTimeoutException e) {
            throw new TaskDispatchException(ErrorCategory.RPC_TIMEOUT, worker.host(),
                    "Task dispatch timed out for worker " + worker.host(), e);
        } catch (IOException e) {
            throw new TaskDispatchException(ErrorCategory.NETWORK, worker.host(),
                    "Task dispatch failed for worker " + worker.host(), e);
        }
    }

    private void injectTraceContext(HttpRequest.Builder builder) {
        tracingProvider.inject(null, builder, HttpRequest.Builder::header);
    }

    private void injectInternalAuth(HttpRequest.Builder builder) {
        if (internalAuthSecret != null && !internalAuthSecret.isEmpty()) {
            builder.header(INTERNAL_AUTH_HEADER, internalAuthSecret);
        }
    }

    private DispatchResult handleResponse(WorkerInfo worker, HttpResponse<byte[]> response,
                                          SubmitTaskRequest submitted) {
        int statusCode = response.statusCode();
        if (statusCode != HTTP_OK) {
            PangrovaErrorCode errorCode = (statusCode == HTTP_SERVICE_UNAVAILABLE)
                    ? PangrovaErrorCode.COORDINATOR_DISPATCH_REJECTED
                    : PangrovaErrorCode.COORDINATOR_DISPATCH_FAILED;
            String message = "Worker returned HTTP " + statusCode;
            if (hasBinaryAck(response)) {
                var ack = deserializeResponse(response.body());
                if (!ack.hasRejected()) {
                    throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                            "Worker submission error must carry a rejected acknowledgement");
                }
                message += ": " + ack.getRejected().getReason();
            }
            throw new PangrovaException(errorCode, message);
        }

        if (!hasBinaryAck(response)) {
            throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Worker did not return a binary task acknowledgement");
        }
        var ack = deserializeResponse(response.body());
        var admitted = ack.getAdmitted();
        if (!ack.hasAdmitted() || !admitted.getTaskId().equals(submitted.taskRequest().getAttempt().getTaskId())) {
            throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Worker acknowledgement does not match the submitted task identity");
        }
        boolean resultTask = submitted.taskRequest().getExecutionOptions().getDirectResultOutput();
        if (resultTask != admitted.hasResultEndpoint()) {
            throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Worker result endpoint does not match the admitted result task scope");
        }

        try {
            return new DispatchResult(worker.host(), admitted.getTaskId(), resultEndpoint(admitted),
                    worker.workerId(), shuffleEndpoint(admitted));
        } catch (IllegalArgumentException failure) {
            throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Worker returned an invalid task endpoint", failure);
        }
    }

    private static boolean hasBinaryAck(HttpResponse<byte[]> response) {
        return response.headers().firstValue("Content-Type")
                .filter(SubmitTaskRequest.MEDIA_TYPE::equalsIgnoreCase).isPresent();
    }

    private static ResultEndpoint resultEndpoint(TaskAdmitted admitted) {
        if (!admitted.hasResultEndpoint()) return null;
        var endpoint = admitted.getResultEndpoint();
        int port = checkPort(endpoint.getPort(), "Invalid result endpoint");
        if (endpoint.getHost().isBlank() || endpoint.getTicket().isBlank() || endpoint.getProtocol().isBlank()) {
            throw new IllegalArgumentException("Invalid result endpoint");
        }
        return new ResultEndpoint(endpoint.getHost(), port, endpoint.getTicket(), endpoint.getProtocol());
    }

    private static TaskShuffleEndpoint shuffleEndpoint(TaskAdmitted admitted) {
        if (!admitted.hasShuffleEndpoint()) return null;
        var endpoint = admitted.getShuffleEndpoint();
        checkPort(endpoint.getPort(), "Invalid shuffle endpoint");
        if (endpoint.getHost().isBlank() || endpoint.getPartitionTicketsCount() == 0) {
            throw new IllegalArgumentException("Invalid shuffle endpoint");
        }
        for (int partition = 0; partition < endpoint.getPartitionTicketsCount(); partition++) {
            var ticket = endpoint.getPartitionTickets(partition);
            if (ticket.getPartitionId() != partition || ticket.getSignedTicket().isEmpty()
                    || ticket.getExpiresAtEpochMs() <= 0) {
                throw new IllegalArgumentException("Invalid shuffle ticket for partition " + partition);
            }
        }
        return endpoint;
    }

    private static TaskSubmitAck deserializeResponse(byte[] body) {
        try {
            var ack = TaskSubmitAck.parseFrom(body);
            if (!ack.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Unexpected fields in task acknowledgement");
            }
            return ack;
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            throw new PangrovaException(PangrovaErrorCode.PROTOCOL_DESERIALIZATION_FAILED,
                    "Failed to decode task acknowledgement", e);
        }
    }

    /**
     * Asynchronously dispatches a task using HttpClient.sendAsync.
     * Circuit breaker is checked before dispatch; success/failure recorded on completion.
     */
    @Override
    public CompletableFuture<DispatchResult> dispatchAsync(SubmitTaskRequest request, WorkerInfo worker) {
        return sendTaskAsync(request, worker, false);
    }

    @Override
    public CompletableFuture<DispatchResult> dispatchBoundAsync(SubmitTaskRequest request, WorkerInfo worker) {
        return sendTaskAsync(request, worker, true);
    }

    private CompletableFuture<DispatchResult> sendTaskAsync(SubmitTaskRequest request, WorkerInfo worker,
            boolean alreadyBound) {
        checkNotNull(request, "request must not be null");
        checkNotNull(worker, "worker must not be null");
        String breakerKey = breakerKey(worker.host());
        if (!circuitBreakerPolicy.allowRequest(breakerKey)) {
            return CompletableFuture.failedFuture(new CircuitBreakerOpenException(worker.host()));
        }

        var stamped = alreadyBound ? request
                : bindSourceInput(bindControlIdentity(bindWorkerIdentity(request, worker)));
        requirePrivateTaskTransport(stamped, worker);
        byte[] body;
        try {
            verifyControlIdentityStillCurrent(stamped, worker);
            body = selectedBody(stamped, worker);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(classifyAndWrap(failure, worker.host()));
        }
        long deadline = System.nanoTime() + EPOCH_CATCHUP_TIMEOUT_NANOS;

        return sendAsyncWithEpochCatchup(stamped, worker, body, deadline, false)
                .thenApply(result -> {
                    circuitBreakerPolicy.recordSuccess(breakerKey);
                    return result;
                })
                .exceptionally(ex -> {
                    TaskDispatchException classified = classifyAndWrap(ex, worker.host());
                    settleCircuitBreaker(breakerKey, classified);
                    throw classified;
                });
    }

    private byte[] selectedBody(SubmitTaskRequest stamped, WorkerInfo worker) {
        if (!stamped.taskApproval().isEmpty()) {
            throw new IllegalStateException("Task selection must originate at dispatch");
        }
        MetaTaskSelectionEmitter emitter = metaTaskSelectionEmitter;
        var approval = emitter == null ? com.google.protobuf.ByteString.EMPTY : emitter.emit(stamped, worker);
        if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(stamped.taskRequest())
                != approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)) {
            throw new IllegalStateException("Remote Shuffle requires a signed Meta partition before dispatch");
        }
        return stamped.encode(approval);
    }

    private static boolean privateTask(SubmitTaskRequest request) {
        return request.copySourceRead() != null
                || org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(request.taskRequest());
    }

    private void requirePrivateTaskTransport(SubmitTaskRequest request, WorkerInfo worker) {
        if (privateTask(request)) {
            if (copyTaskTlsClient == null || worker.copyTaskTlsPort() == 0
                    || internalAuthSecret == null || internalAuthSecret.isBlank()) {
                throw new IllegalStateException(
                        "Private task dispatch requires registered mTLS port and service identity");
            }
        }
    }

    private HttpClient taskClient(SubmitTaskRequest request) {
        return privateTask(request) ? copyTaskTlsClient : httpClient;
    }

    private static String taskUrl(SubmitTaskRequest request, WorkerInfo worker) {
        boolean secured = privateTask(request);
        return (secured ? "https://" : "http://") + worker.host() + ":"
                + (secured ? worker.copyTaskTlsPort() : worker.httpPort()) + "/v1/task";
    }

    private CompletableFuture<DispatchResult> sendAsyncWithEpochCatchup(
            SubmitTaskRequest stamped, WorkerInfo worker, byte[] body, long deadline, boolean epochRetry) {
        HttpRequest submitRequest;
        try {
            verifyControlIdentityStillCurrent(stamped, worker);
            submitRequest = buildSubmitRequest(stamped, worker, body, deadline, epochRetry);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        return taskClient(stamped).sendAsync(submitRequest, HttpResponse.BodyHandlers.ofByteArray())
                .thenCompose(response -> {
                    if (response.statusCode() != HTTP_EPOCH_AHEAD) {
                        try {
                            return CompletableFuture.completedFuture(handleResponse(worker, response, stamped));
                        } catch (RuntimeException e) {
                            return CompletableFuture.failedFuture(e);
                        }
                    }
                    if (System.nanoTime() >= deadline) {
                        return CompletableFuture.failedFuture(epochCatchupExpired(worker));
                    }
                    // HTTP 425 is emitted before admission. Retry the identical attempt only
                    // after the Worker learns this epoch from its authenticated control channel.
                    return CompletableFuture.supplyAsync(() -> Boolean.TRUE,
                                    CompletableFuture.delayedExecutor(
                                            EPOCH_CATCHUP_RETRY_MS, TimeUnit.MILLISECONDS))
                            .thenCompose(ignored -> sendAsyncWithEpochCatchup(
                                    stamped, worker, body, deadline, true));
                });
    }

    private HttpRequest buildSubmitRequest(SubmitTaskRequest request, WorkerInfo worker,
                                          byte[] body, long deadline, boolean epochRetry) {
        String url = taskUrl(request, worker);
        LOG.debug("event=task_dispatch url={}", url);

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Content-Type", SubmitTaskRequest.MEDIA_TYPE)
                .header("Accept", SubmitTaskRequest.MEDIA_TYPE)
                .timeout(dispatchRequestTimeout(deadline - System.nanoTime(), epochRetry, worker))
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));

        injectTraceContext(builder);
        injectInternalAuth(builder);
        return builder.build();
    }

    /**
     * Builds the compound breaker key for a given worker host.
     * The key has the form "coordinator-to-worker#host", which allows
     * ResilienceRegistry to look up the coordinator-to-worker config template
     * while maintaining per-host state.
     */
    private static String breakerKey(String workerHost) {
        return BREAKER_SERVICE + "#" + workerHost;
    }

    /**
     * Settles the circuit breaker after a dispatch failure.
     * F-RESIL-02: NETWORK and RPC_TIMEOUT errors record failure (worker is down).
     * F-RESIL-05: WORKER_BUSY (503 backpressure) records success to settle the permit
     * (worker is alive but temporarily overloaded).
     * CONTROL_FENCED also settles the permit without blaming the Worker.
     * WORKER_FATAL records failure (unknown/fatal error).
     */
    private void settleCircuitBreaker(String breakerTarget, TaskDispatchException classified) {
        switch (classified.getCategory()) {
            case NETWORK, RPC_TIMEOUT, WORKER_FATAL ->
                circuitBreakerPolicy.recordFailure(breakerTarget, classified);
            case WORKER_BUSY, CONTROL_FENCED ->
                circuitBreakerPolicy.recordSuccess(breakerTarget);
            default -> throw new IllegalStateException(
                    "Unhandled ErrorCategory: " + classified.getCategory());
        }
    }

    /**
     * Classifies a dispatch exception by inspecting its type and wraps it in a
     * {@link TaskDispatchException} carrying the appropriate {@link ErrorCategory}.
     *
     * <p>Classification rules:</p>
     * <ul>
     *   <li>{@link ConnectException} / general {@link IOException} → {@link ErrorCategory#NETWORK}</li>
     *   <li>{@link HttpTimeoutException} / {@link HttpConnectTimeoutException} /
     *       {@link TimeoutException} → {@link ErrorCategory#RPC_TIMEOUT}</li>
     *   <li>{@link PangrovaException} with {@code COORDINATOR_DISPATCH_REJECTED}
     *       maps to {@link ErrorCategory#WORKER_BUSY}</li>
     *   <li>All other exceptions → {@link ErrorCategory#WORKER_FATAL}</li>
     * </ul>
     */
    TaskDispatchException classifyAndWrap(Throwable ex, String workerHost) {
        Throwable cause = (ex instanceof java.util.concurrent.CompletionException) ? ex.getCause() : ex;
        if (cause == null) {
            cause = ex;
        }

        if (cause instanceof TaskDispatchException existing) {
            return existing;
        }
        ErrorCategory category = classifyException(cause);
        LOG.debug("event=dispatch_exception_classified workerHost={} category={} exceptionType={}",
                workerHost, category, cause.getClass().getSimpleName());
        return new TaskDispatchException(category, workerHost,
                "Task dispatch failed for worker " + workerHost + " [" + category + "]", cause);
    }

    private ErrorCategory classifyException(Throwable cause) {
        if (cause instanceof HttpTimeoutException || cause instanceof HttpConnectTimeoutException) {
            return ErrorCategory.RPC_TIMEOUT;
        }
        if (cause instanceof TimeoutException) {
            return ErrorCategory.RPC_TIMEOUT;
        }
        if (cause instanceof ConnectException) {
            return ErrorCategory.NETWORK;
        }
        if (cause instanceof IOException) {
            return ErrorCategory.NETWORK;
        }
        if (cause instanceof PangrovaException ae
                && ae.getErrorCode() == PangrovaErrorCode.COORDINATOR_DISPATCH_REJECTED) {
            return ErrorCategory.WORKER_BUSY;
        }
        return ErrorCategory.WORKER_FATAL;
    }

    @Override
    public CompletableFuture<Boolean> injectDynamicFilter(TaskAttemptId attempt,
            RuntimeFilterBinding update, WorkerInfo worker) {
        return taskControlClient.injectDynamicFilter(attempt, update, worker);
    }

    @Override
    public SchedulerCancelResult cancelTask(SubmitTaskRequest request, String workerHost, int httpPort) {
        return cancelTask(request, workerHost, httpPort, WorkerTaskControlClient.CANCEL_TIMEOUT);
    }

    @Override
    public SchedulerCancelResult cancelTask(SubmitTaskRequest request, String workerHost, int httpPort,
            Duration timeout) {
        org.pangrova.common.validation.Preconditions.requirePositiveDuration(timeout, "Cancellation timeout");
        if (!request.taskRequest().getAttempt().hasWorkerExecutionIdentity()) {
            return SchedulerCancelResult.failed("Issued task has no physical Worker execution identity", false);
        }
        var seal = CanonicalTaskAdmissionSeals.create(request.taskRequest());
        var destinations = controlDestinations(seal, workerHost, httpPort);
        if (destinations.size() != 1) {
            return SchedulerCancelResult.failed("Ambiguous current Worker admission domain", true);
        }
        var address = destinations.get(0);
        return taskControlClient.cancelTask(seal, address.host(), address.port(), timeout);
    }

    /** Sends an already journaled managed FILE preparation using the existing private mTLS transport. */
    @Override
    public org.pangrova.protocol.v2.SourcePreparationResult prepareManagedFile(
            org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest request,
            ManagedFilePreparationTransport.Target target) {
        var transport = copyTaskTlsClient;
        requireCurrentManagedFileTarget(request, target, transport);
        long remaining = request.preparation().getDeadlineEpochMs() - System.currentTimeMillis();
        if (remaining <= 0) throw new IllegalStateException("Managed FILE preparation deadline elapsed");
        try {
            var endpoint = new URI("https", null, target.host(), target.copyTaskTlsPort(),
                    "/v1/task/copy-stage/managed-file", null, null);
            var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
            var builder = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(remaining))
                    .header("Content-Type", "application/json").header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(mapper.writeValueAsBytes(request)));
            injectTraceContext(builder);
            injectInternalAuth(builder);
            var operation = transport.sendAsync(builder.build(), ignored -> new BoundedSourceReceipt());
            HttpResponse<byte[]> response;
            try {
                response = operation.get(remaining, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
                operation.cancel(true);
                throw new IllegalStateException("Managed FILE preparation outcome unknown");
            } catch (InterruptedException failure) {
                operation.cancel(true);
                throw failure;
            }
            if (response.statusCode() != HTTP_OK
                    || !response.headers().firstValue("Content-Type").orElse("")
                            .split(";", 2)[0].equalsIgnoreCase("application/json")) {
                throw new IllegalStateException("Managed FILE preparation outcome not established");
            }
            return mapper.readValue(response.body(),
                    org.pangrova.protocol.rest.copy.preparation.PrepareCopySourceResponse.class).resultFor(request);
        } catch (IOException | java.net.URISyntaxException failure) {
            throw new IllegalStateException("Managed FILE preparation outcome unknown");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Managed FILE preparation interrupted; outcome unknown");
        }
    }

    private void requireCurrentManagedFileTarget(
            org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest request,
            ManagedFilePreparationTransport.Target target, HttpClient transport) {
        var attempt = request.preparation().getAttempt();
        if (transport == null || internalAuthSecret == null || internalAuthSecret.isBlank()
                || !target.workerId().equals(request.source().scope().workerId())
                || !target.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())
                || controlEpochSupplier == null || controlEpochSupplier.getAsLong() != attempt.getControlEpoch()
                || executionOwnerResolver == null
                || !ExecutionOwnerIdentity.from(attempt.getExecutionOwner()).equals(
                        executionOwnerResolver.apply(attempt.getQueryOrJobId()))) {
            throw new IllegalStateException("Managed FILE preparation requires current private Worker transport");
        }
    }

    /** Dispatches an already committed, independently authorized read on its exact original private Worker. */
    public FrozenStageReadCommand.Observation readFrozenStage(TaskStateEvent issued, FrozenStageReadAssignment read) {
        var transport = copyTaskTlsClient;
        var seal = read.seal();
        var attempt = seal.getAttempt();
        if (transport == null || internalAuthSecret == null || internalAuthSecret.isBlank()
                || issued.issuance() == null || !"SCHEDULED".equals(issued.state())
                || !java.util.Arrays.equals(seal.toByteArray(), issued.issuance().admissionSeal())
                || controlEpochSupplier == null || controlEpochSupplier.getAsLong() != attempt.getControlEpoch()
                || executionOwnerResolver == null || !ExecutionOwnerIdentity.from(attempt.getExecutionOwner())
                        .equals(executionOwnerResolver.apply(attempt.getQueryOrJobId()))) {
            throw new IllegalStateException("Stage FILE read requires the current original private transport");
        }
        var worker = originalWorker(issued).filter(candidate -> candidate.copyTaskTlsPort() > 0
                && candidate.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE).orElseThrow(
                        () -> new IllegalStateException("Original frozen FILE Worker is not currently registered"));
        long remaining = seal.getDeadlineEpochMs() - System.currentTimeMillis();
        if (remaining <= 0) throw new IllegalStateException("Original Stage FILE read deadline elapsed");
        var command = FrozenStageReadCommand.from(issued.context().eventId(), read);
        try {
            var endpoint = new URI("https", null, worker.host(), worker.copyTaskTlsPort(),
                    FrozenStageReadCommand.PATH, null, null);
            var builder = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(remaining))
                    .header("Content-Type", "application/json").header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(
                            CompactionStageFrames.write(command, FrozenStageReadCommand.MAX_BYTES)));
            injectTraceContext(builder);
            injectInternalAuth(builder);
            var operation = transport.sendAsync(builder.build(),
                    ignored -> new BoundedSourceReceipt(FrozenStageReadCommand.MAX_BYTES));
            HttpResponse<byte[]> response;
            try {
                response = operation.get(remaining, TimeUnit.MILLISECONDS);
            } catch (ExecutionException | TimeoutException failure) {
                operation.cancel(true);
                throw new IllegalStateException("Stage FILE read outcome unknown");
            } catch (InterruptedException failure) {
                operation.cancel(true);
                throw failure;
            }
            if (response.statusCode() != HTTP_OK
                    || !response.headers().firstValue("Content-Type").orElse("")
                            .split(";", 2)[0].equalsIgnoreCase("application/json")) {
                throw new IllegalStateException("Stage FILE read outcome not established");
            }
            var observation = CompactionStageFrames.read(new java.io.ByteArrayInputStream(response.body()),
                    FrozenStageReadCommand.MAX_BYTES, FrozenStageReadCommand.Observation.class);
            if (observation == null) throw new IllegalStateException("Missing Stage FILE read observation");
            observation.require(command, read.maxReadBytes());
            return observation;
        } catch (IOException | java.net.URISyntaxException failure) {
            throw new IllegalStateException("Stage FILE read outcome unknown");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Stage FILE read interrupted; outcome unknown");
        }
    }

    /** Sends a previously journaled retained read only to the exact original private Worker. */
    public RetainedStageFileWindow.Joined readRetainedStageFile(TaskStateEvent issued,
            RetainedStageFileAdmission admission) {
        var window = admission.window(issued.context().eventId());
        var transport = copyTaskTlsClient;
        var fact = issued.issuance();
        if (transport == null || internalAuthSecret == null || internalAuthSecret.isBlank()
                || fact == null || !"SCHEDULED".equals(issued.state())
                || fact.managedSourceReads() == null
                || fact.managedSourceReads().memberships().size() != 1
                || !fact.managedSourceReads().paimonMemberships().isEmpty()
                || controlEpochSupplier == null || executionOwnerResolver == null) {
            throw new IllegalStateException("Retained FILE requires its original journaled private Worker issuance");
        }
        try {
            var seal = admission.seal();
            var source = admission.identity();
            var membership = fact.managedSourceReads().memberships().get(0);
            if (!java.util.Arrays.equals(fact.admissionSeal(), seal.toByteArray())
                    || !membership.catalog().equals(source.deployment().catalog())
                    || !membership.incarnation().equals(source.deployment().incarnation())
                    || membership.revision() != source.deployment().revision()
                    || !membership.tenant().equals(source.table().tenant())
                    || !membership.fingerprint().equals(source.snapshot().membershipId())
                    || membership.version() != source.snapshot().version()
                    || !membership.manifestSha256().equals(source.snapshot().manifestSha256())
                    || !membership.schemaSha256().equals(source.snapshot().schemaSha256())) {
                throw new IllegalStateException("Retained FILE assignment differs from the committed source root");
            }
            var attempt = seal.getAttempt();
            var checksum = java.util.HexFormat.of().formatHex(
                    seal.getCanonicalRequestChecksum().getDigest().toByteArray());
            if (controlEpochSupplier.getAsLong() != attempt.getControlEpoch()
                    || !ExecutionOwnerIdentity.from(attempt.getExecutionOwner())
                            .equals(executionOwnerResolver.apply(issued.queryId()))
                    || !checksum.equals(window.admissionSha256())
                    || !checksum.equals(fact.managedSourceReads().attemptSha256())) {
                throw new IllegalStateException("Retained FILE window differs from its original task owner");
            }
            var worker = originalWorker(issued).filter(candidate -> candidate.copyTaskTlsPort() > 0
                    && candidate.healthState() == org.pangrova.scheduler.api.enums.HealthState.ACTIVE)
                    .orElseThrow(() -> new IllegalStateException("Retained FILE original Worker is unavailable"));
            long remaining = seal.getDeadlineEpochMs() - System.currentTimeMillis();
            if (remaining <= 0) throw new IllegalStateException("Retained FILE owner has expired");
            var endpoint = new URI("https", null, worker.host(), worker.copyTaskTlsPort(),
                    RetainedStageFileWindow.PATH, null, null);
            var builder = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(remaining))
                    .header("Content-Type", "application/json").header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(
                            CompactionStageFrames.write(window, RetainedStageFileWindow.MAX_REQUEST_BYTES)));
            injectTraceContext(builder);
            injectInternalAuth(builder);
            var operation = transport.sendAsync(builder.build(),
                    ignored -> new BoundedSourceReceipt(RetainedStageFileWindow.MAX_REPLY_BYTES));
            HttpResponse<byte[]> response;
            try {
                response = operation.get(remaining, TimeUnit.MILLISECONDS);
            } catch (ExecutionException | TimeoutException failure) {
                operation.cancel(true);
                throw new IllegalStateException("Retained FILE Worker outcome unknown");
            } catch (InterruptedException failure) {
                operation.cancel(true);
                throw failure;
            }
            if (response.statusCode() != HTTP_OK
                    || !response.headers().firstValue("Content-Type").orElse("")
                            .split(";", 2)[0].equalsIgnoreCase("application/json")) {
                throw new IllegalStateException("Retained FILE Worker outcome not established");
            }
            var joined = CompactionStageFrames.read(new java.io.ByteArrayInputStream(response.body()),
                    RetainedStageFileWindow.MAX_REPLY_BYTES, RetainedStageFileWindow.Joined.class);
            if (joined == null) throw new IllegalStateException("Missing original retained FILE response");
            joined.require(window);
            return joined;
        } catch (IOException | java.net.URISyntaxException failure) {
            throw new IllegalStateException("Retained FILE Worker outcome unknown");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Retained FILE read interrupted; outcome unknown");
        }
    }

    private static final class BoundedSourceReceipt implements HttpResponse.BodySubscriber<byte[]> {
        private static final int MAX_PREPARATION_RECEIPT_BYTES = 96 * 1024;

        private final long maxBytes;
        private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
        private java.util.concurrent.Flow.Subscription subscription;
        private long received;

        BoundedSourceReceipt() { this(MAX_PREPARATION_RECEIPT_BYTES); }

        BoundedSourceReceipt(int maxBytes) { this.maxBytes = maxBytes; }

        @Override public java.util.concurrent.CompletionStage<byte[]> getBody() { return delegate.getBody(); }
        @Override public void onSubscribe(java.util.concurrent.Flow.Subscription incoming) {
            subscription = incoming;
            delegate.onSubscribe(incoming);
        }
        @Override public void onNext(List<java.nio.ByteBuffer> buffers) {
            for (var buffer : buffers) received += buffer.remaining();
            if (received > maxBytes) {
                subscription.cancel();
                delegate.onError(new IOException("Managed FILE receipt exceeds its control bound"));
                return;
            }
            delegate.onNext(buffers);
        }
        @Override public void onError(Throwable failure) { delegate.onError(failure); }
        @Override public void onComplete() { delegate.onComplete(); }
    }

    /** Unlike exit recovery, admission replay must target the very same registered physical incarnation. */
    @Override
    public java.util.Optional<WorkerInfo> originalWorker(TaskStateEvent issued) {
        var inventory = recoveryWorkers;
        if (inventory == null) return java.util.Optional.empty();
        try {
            var fact = java.util.Objects.requireNonNull(issued.issuance());
            var seal = TaskAdmissionSealRequest.parseFrom(fact.admissionSeal());
            CanonicalTaskAdmissionSeals.validate(seal, issued.taskId());
            var attempt = seal.getAttempt();
            var owner = attempt.getExecutionOwner();
            if (!attempt.hasWorkerExecutionIdentity() || !issued.queryId().equals(attempt.getQueryOrJobId())
                    || issued.stageId() != attempt.getStageId()
                    || !issued.context().coordinatorId().equals(owner.getOwnerId())
                    || !fact.ownerIncarnation().equals(owner.getOwnerIncarnation())
                    || fact.fencingToken() != owner.getFencingToken()) {
                throw new IllegalArgumentException("Stored original task changed its execution authority");
            }
            var original = attempt.getWorkerExecutionIdentity();
            var candidates = inventory.get().stream()
                    .filter(worker -> worker.workerExecutionIdentity().toProto().equals(original))
                    .toList();
            if (candidates.size() != 1) return java.util.Optional.empty();
            WorkerInfo worker = candidates.get(0);
            return worker.workerId().equals(issued.workerId()) && worker.host().equals(fact.workerHost())
                    && worker.httpPort() == fact.workerHttpPort() ? java.util.Optional.of(worker)
                            : java.util.Optional.empty();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Stored original task seal is malformed", malformed);
        }
    }

    /** Sends the original canonical seal and validates an exit-only response for that exact attempt. */
    @Override
    public CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued) {
        var authority = java.util.Objects.requireNonNull(issued.issuance(), "durable issuance");
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(authority.admissionSeal());
            CanonicalTaskAdmissionSeals.validate(seal, issued.taskId());
            var attempt = seal.getAttempt();
            var owner = attempt.getExecutionOwner();
            if (!attempt.hasWorkerExecutionIdentity() || !issued.queryId().equals(attempt.getQueryOrJobId())
                    || issued.stageId() != attempt.getStageId()
                    || !issued.context().coordinatorId().equals(owner.getOwnerId())
                    || !authority.ownerIncarnation().equals(owner.getOwnerIncarnation())
                    || authority.fencingToken() != owner.getFencingToken()) {
                throw new IllegalArgumentException("Durable task issuance changed its execution identity");
            }
            var destinations = controlDestinations(seal, authority.workerHost(), authority.workerHttpPort());
            if (destinations.size() != 1) {
                return CompletableFuture.completedFuture(
                        SchedulerCancelResult.failed("Ambiguous current Worker admission domain", true));
            }
            var address = destinations.get(0);
            return taskControlClient.recoverTask(seal, address.host(), address.port());
        } catch (InvalidProtocolBufferException | IllegalArgumentException malformed) {
            return CompletableFuture.completedFuture(SchedulerCancelResult.failed(malformed.getMessage(), false));
        }
    }

    private List<RecoveryDestination> controlDestinations(TaskAdmissionSealRequest seal, String host, int port) {
        var inventory = recoveryWorkers;
        if (inventory != null) {
            String domain = seal.getAttempt().getWorkerExecutionIdentity().getAdmissionDomainId();
            var destinations = inventory.get().stream()
                    .filter(worker -> domain.equals(worker.workerExecutionIdentity().admissionDomainId()))
                    .map(worker -> new RecoveryDestination(worker.host(), worker.httpPort(),
                            worker.workerExecutionIdentity()))
                    .distinct().toList();
            if (!destinations.isEmpty()) return destinations;
        }
        return List.of(new RecoveryDestination(host, port, null));
    }

    private record RecoveryDestination(String host, int port,
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity identity) { }
}
