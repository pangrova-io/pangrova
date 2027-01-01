package org.pangrova.worker.task.report;

import org.pangrova.worker.task.TaskStatusReporter;

import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.rest.task.WorkerTelemetryWire;
import org.pangrova.worker.jni.OrdinaryFileTransport;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.common.concurrency.BackoffStrategy;
import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.protocol.constants.TerminalReportDeliveryPolicy;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.protocol.rest.task.GenerationMultipartWire;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reports task status to Coordinator via real HTTP POST /v1/task/status-report. Uses
 * java.net.http.HttpClient and binary Protobuf. Injects W3C trace context
 * into outgoing HTTP headers for distributed tracing. Client side only — no Jetty dependency
 * needed.
 *
 * <p>Final-state reports (FAILED/FINISHED/CANCELLED) use bounded exponential backoff retry.
 * Delivery may still fail after the retry budget is exhausted; non-final-state reports (RUNNING
 * etc.) remain best-effort — loss is compensated by the next heartbeat cycle.</p>
 *
 * <p>Each status report carries a {@code reportSequence} field that serves as an idempotency key.
 * The Coordinator deduplicates by {@code taskId + reportSequence}, making retried deliveries safe.</p>
 *
 * <p>HTTP 409 means the Coordinator has not registered this Worker. A terminal report remains
 * undelivered and is retried while registration can recover.</p>
 */
@Internal
public final class RemoteTaskStatusReporter implements TaskStatusReporter, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RemoteTaskStatusReporter.class);

    static final int MAX_RETRY_ATTEMPTS =
            TerminalReportDeliveryPolicy.ATTEMPTS_PER_ROUND;
    static final long INITIAL_BACKOFF_MS =
            org.pangrova.protocol.constants.TerminalReportDeliveryPolicy.INITIAL_BACKOFF.toMillis();
    static final long MAX_BACKOFF_MS =
            org.pangrova.protocol.constants.TerminalReportDeliveryPolicy.MAX_BACKOFF.toMillis();
    private static final long ROUND_TIMEOUT_MS = terminalRoundTimeoutMillis();
    private static final String FINAL_STATE_FAILED = "FAILED";
    private static final String FINAL_STATE_FINISHED = "FINISHED";
    private static final String FINAL_STATE_CANCELLED = "CANCELLED";

    private final HttpClient httpClient;
    private final org.pangrova.transport.http.client.ManagedHttpClient managedClient;
    private volatile String baseUrl;
    private final TracingProvider tracingProvider;
    private final LongCounter reportFailedCounter;
    private final String internalAuthSecret;
    private final TerminalAttempts terminalAttempts = new TerminalAttempts();
    // Progress has an independent, bounded, no-wait transport budget. It cannot occupy the
    // terminal queue or delay the Native completion monitor while awaiting an HTTP response.
    private final Semaphore progressSlots = new Semaphore(TerminalAttempts.MAX_ACTIVE);
    private final Set<CompletableFuture<HttpResponse<byte[]>>> progressRequests = ConcurrentHashMap.newKeySet();
    private volatile boolean progressClosed;
    private volatile FileTransport fileTransport;

    private record FileTransport(String origin, org.pangrova.transport.http.client.ManagedHttpClient client) {}

    /** Borrows the live scoped custody transport without exposing the reporter's other operations. */
    @Internal
    public OrdinaryFileTransport ordinaryFileTransport() {
        return new OrdinaryFileTransport() {
            @Override public TaskFileCustodyReply exchangeFile(TaskFileCustodyWire file, TaskFileCustodyRequest request,
                    long deadlineEpochMs) {
                return RemoteTaskStatusReporter.this.exchangeFile(file, request, deadlineEpochMs);
            }

            @Override public TaskFileCustodyReply retainFileAcknowledgement(TaskFileCustodyWire file,
                    TaskFileCustodyRequest request) {
                return RemoteTaskStatusReporter.this.retainFileAcknowledgement(file, request);
            }
        };
    }

    /** Separates the scoped mTLS client from ordinary reports, including across Coordinator failover. */
    public synchronized void installFileTransport(String origin, javax.net.ssl.SSLContext tls) {
        var uri = URI.create(origin);
        if (progressClosed || fileTransport != null || !uri.isAbsolute() || !"https".equals(uri.getScheme())
                || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                || uri.getRawFragment() != null || !uri.getRawPath().isEmpty()) {
            throw new IllegalArgumentException("Expected the trusted ordinary file receipt origin");
        }
        fileTransport = new FileTransport(origin, org.pangrova.transport.http.client.HttpClientFactory.create(
                org.pangrova.transport.http.client.HttpClientConfig.DEFAULT, java.util.Objects.requireNonNull(tls)));
    }

    /**
     * Creates and owns the HTTP client and registers the terminal delivery failure counter.
     *
     * @param coordinatorBaseUrl full base URL including scheme (e.g. "https://coordinator:8443")
     * @param tracingProvider tracing context propagation
     */
    public RemoteTaskStatusReporter(
            String coordinatorBaseUrl, TracingProvider tracingProvider,
            MetricsProvider metricsProvider, String internalAuthSecret) {
        this(coordinatorBaseUrl, tracingProvider, metricsProvider, internalAuthSecret, null);
    }

    /** Uses the existing managed HTTP transport and the deployment's own mutually authenticated TLS context. */
    public RemoteTaskStatusReporter(String coordinatorBaseUrl, TracingProvider tracingProvider,
            MetricsProvider metricsProvider, String internalAuthSecret, javax.net.ssl.SSLContext tls) {
        if (tls != null && !"https".equals(URI.create(coordinatorBaseUrl).getScheme())) {
            throw new IllegalArgumentException("Mutually authenticated task reporting requires HTTPS");
        }
        checkNotNull(coordinatorBaseUrl, "coordinatorBaseUrl must not be null");
        checkNotNull(tracingProvider, "tracingProvider must not be null");
        this.baseUrl = coordinatorBaseUrl;
        this.tracingProvider = tracingProvider;
        this.internalAuthSecret = normalizeSecret(internalAuthSecret);
        this.reportFailedCounter = deliveryFailures(metricsProvider);
        this.managedClient = org.pangrova.transport.http.client.HttpClientFactory.create(
                org.pangrova.transport.http.client.HttpClientConfig.DEFAULT, tls);
        this.httpClient = managedClient.httpClient();
    }

    /**
     * Constructs reporter with custom HTTP client and metrics provider.
     *
     * @param coordinatorBaseUrl full base URL including scheme (e.g. "https://coordinator:8443")
     * @param httpClient JDK HttpClient for sending requests
     * @param tracingProvider tracing context propagation
     * @param metricsProvider metrics recording for terminal delivery failures
     */
    public RemoteTaskStatusReporter(
            String coordinatorBaseUrl,
            HttpClient httpClient,
            TracingProvider tracingProvider,
            MetricsProvider metricsProvider,
            String internalAuthSecret) {
        checkNotNull(coordinatorBaseUrl, "coordinatorBaseUrl must not be null");
        checkNotNull(httpClient, "httpClient must not be null");
        checkNotNull(tracingProvider, "tracingProvider must not be null");
        this.baseUrl = coordinatorBaseUrl;
        this.httpClient = httpClient;
        this.managedClient = null; // externally provided — caller owns lifecycle
        this.tracingProvider = tracingProvider;
        this.internalAuthSecret = normalizeSecret(internalAuthSecret);
        this.reportFailedCounter = deliveryFailures(metricsProvider);
    }

    /**
     * Updates the Coordinator target address for status reporting. Thread-safe: baseUrl is
     * volatile, so subsequent report() calls will use the new target without synchronization.
     *
     * @param newBaseUrl full base URL including scheme (e.g. "https://coordinator:8443")
     */
    public void updateTarget(String newBaseUrl) {
        checkNotNull(newBaseUrl, "newBaseUrl must not be null");
        this.baseUrl = newBaseUrl;
        LOG.info("event=status_reporter_target_update baseUrl={}", this.baseUrl);
    }

    /**
     * Stops best-effort progress requests and shuts down the HTTP client thread pool if owned.
     * An externally provided HttpClient remains open.
     */
    @Override
    public synchronized void close() {
        progressClosed = true;
        var file = fileTransport;
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null,
                () -> progressRequests.forEach(request -> request.cancel(true)),
                () -> {
                    if (file != null) {
                        file.client().close();
                        fileTransport = null;
                    }
                },
                () -> { if (managedClient != null) managedClient.close(); });
    }

    @Override
    public void report(TaskStatusReport report) {
        checkNotNull(report, "report must not be null");
        if (isFinalState(report.state())) {
            awaitTerminalReport(report);
            return;
        }
        reportProgress(report);
    }

    @Override
    public void reportProgress(TaskStatusReport report) {
        checkNotNull(report, "report must not be null");
        if (isFinalState(report.state())) {
            throw new IllegalArgumentException("Terminal report must use terminal delivery: " + report.taskId());
        }
        if (progressClosed || !progressSlots.tryAcquire()) {
            LOG.debug("event=progress_report_skipped taskId={} reportSequence={}",
                    report.taskId(), report.reportSequence());
            return;
        }
        CompletableFuture<HttpResponse<byte[]>> response;
        try {
            byte[] body = serializeReport(report);
            if (body == null || progressClosed) {
                progressSlots.release();
                return;
            }
            var builder = postRequest(HttpRequest.BodyPublishers.ofByteArray(body))
                    .timeout(TerminalReportDeliveryPolicy.REQUEST_TIMEOUT);
            injectTraceContext(builder);
            response = httpClient.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            progressRequests.add(response);
        } catch (RuntimeException | Error failure) {
            progressSlots.release();
            LOG.warn("event=progress_report_failed taskId={} reportSequence={} error={}",
                    report.taskId(), report.reportSequence(), failure.toString());
            if (failure instanceof Error error) throw error;
            return;
        }
        response.whenComplete((reply, failure) -> {
            progressRequests.remove(response);
            progressSlots.release();
            if (failure != null && !progressClosed) {
                LOG.debug("event=progress_report_failed taskId={} reportSequence={} error={}",
                        report.taskId(), report.reportSequence(), failure.toString());
            } else if (failure == null && !handleResponseStatus(reply, report)) {
                LOG.debug("event=progress_report_not_acknowledged taskId={} reportSequence={}",
                        report.taskId(), report.reportSequence());
            }
            // Do not retry ephemeral progress. FINISHED may already have been
            // accepted with a later sequence, and remains the authoritative state.
        });
        if (progressClosed) response.cancel(true);
    }

    private void awaitTerminalReport(TaskStatusReport report) {
        var delivery = reportTerminal(report).toCompletableFuture();
        try {
            delivery.get();
        } catch (InterruptedException interrupted) {
            delivery.cancel(false);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Terminal task report was interrupted: " + report.taskId(), interrupted);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) throw cause;
            if (failure.getCause() instanceof Error cause) throw cause;
            throw new IllegalStateException("Terminal task report failed: " + report.taskId(), failure.getCause());
        }
    }

    /**
     * Sends a final-state report with bounded exponential backoff retry. Initial backoff: 1s, max
     * backoff: 30s, max attempts: 5. On exhaustion, records {@code task_status_report_failed}
     * metric.
     */
    @Override
    public CompletionStage<Void> reportTerminal(TaskStatusReport report) {
        checkNotNull(report, "report must not be null");
        if (!isFinalState(report.state())) {
            throw new IllegalArgumentException("Report is not terminal: " + report.taskId());
        }
        byte[] body = serializeReport(report);
        if (body == null) {
            reportFailedCounter.add(1);
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Cannot serialize terminal task report: " + report.taskId()));
        }
        var traceHeaders = new HashMap<String, String>();
        tracingProvider.inject(null, traceHeaders, Map::put);
        var round = new TerminalRound(report, HttpRequest.BodyPublishers.ofByteArray(body), Map.copyOf(traceHeaders),
                BackoffStrategy.retry(INITIAL_BACKOFF_MS, MAX_BACKOFF_MS),
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ROUND_TIMEOUT_MS), new CompletableFuture<>());
        // Including time spent waiting for a transport slot, one round fits the
        // same delivery horizon and ACK retention budget used by the Coordinator.
        round.delivery().orTimeout(ROUND_TIMEOUT_MS, TimeUnit.MILLISECONDS).whenComplete((ignored, failure) -> {
            if (failure instanceof TimeoutException) {
                reportFailedCounter.add(1);
                LOG.warn("event=terminal_report_round_timeout taskId={} reportSequence={}",
                        report.taskId(), report.reportSequence());
            }
        });
        enqueueTerminalAttempt(round, 1);
        return round.delivery();
    }

    private void enqueueTerminalAttempt(TerminalRound round, int attempt) {
        var delivery = round.delivery();
        if (delivery.isDone()) return;
        try {
            terminalAttempts.startOrQueue(() -> sendTerminalAttempt(round, attempt), delivery);
        } catch (RejectedExecutionException failure) {
            reportFailedCounter.add(1);
            delivery.completeExceptionally(failure);
        }
    }

    private void sendTerminalAttempt(TerminalRound round, int attempt) {
        var delivery = round.delivery();
        long remainingNanos = round.deadlineNanos() - System.nanoTime();
        if (delivery.isDone() || remainingNanos <= 0) {
            terminalAttempts.release();
            return;
        }
        try {
            Duration timeout = Duration.ofNanos(Math.min(
                    TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toNanos(), remainingNanos));
            var builder = postRequest(round.body()).timeout(timeout);
            round.traceHeaders().forEach(builder::header);
            var response = httpClient.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            response.whenComplete((reply, failure) -> {
                terminalAttempts.release();
                if (delivery.isDone()) return;
                try {
                    onTerminalAttempt(round, attempt, reply, failure);
                } catch (RuntimeException | Error unexpected) {
                    delivery.completeExceptionally(unexpected);
                }
            });
        } catch (RuntimeException | Error failure) {
            terminalAttempts.release();
            delivery.completeExceptionally(failure);
        }
    }

    private void onTerminalAttempt(TerminalRound round, int attempt,
                                   HttpResponse<byte[]> response, Throwable failure) {
        var report = round.report();
        var delivery = round.delivery();
        if (failure == null && handleResponseStatus(response, report)) {
            if (attempt > 1) {
                LOG.info("event=final_state_report_retry_succeeded taskId={} reportSequence={} attempt={}",
                        report.taskId(), report.reportSequence(), attempt);
            }
            delivery.complete(null);
            return;
        }
        if (failure != null) {
            LOG.warn("event=status_report_failed taskId={} reportSequence={} error={}",
                    report.taskId(), report.reportSequence(), failure.toString());
        }
        if (attempt < MAX_RETRY_ATTEMPTS) {
            long backoffMs = round.backoff().next();
            LOG.warn("event=final_state_report_retry taskId={} reportSequence={} attempt={} nextBackoffMs={}",
                    report.taskId(), report.reportSequence(), attempt, backoffMs);
            CompletableFuture.delayedExecutor(backoffMs, TimeUnit.MILLISECONDS)
                    .execute(() -> enqueueTerminalAttempt(round, attempt + 1));
            return;
        }
        reportFailedCounter.add(1);
        LOG.error("event=final_state_report_exhausted taskId={} queryId={} state={} "
                        + "reportSequence={} maxAttempts={}",
                report.taskId(),
                report.queryId(),
                report.state(),
                report.reportSequence(),
                MAX_RETRY_ATTEMPTS);
        delivery.completeExceptionally(new IllegalStateException(
                "Terminal task report was not acknowledged: " + report.taskId(), failure));
    }

    private static long terminalRoundTimeoutMillis() {
        long timeout = MAX_RETRY_ATTEMPTS * TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis();
        var backoff = BackoffStrategy.retry(INITIAL_BACKOFF_MS, MAX_BACKOFF_MS);
        for (int attempt = 1; attempt < MAX_RETRY_ATTEMPTS; attempt++) timeout += backoff.next();
        return timeout;
    }

    private record TerminalRound(TaskStatusReport report, HttpRequest.BodyPublisher body,
                                 Map<String, String> traceHeaders,
                                 BackoffStrategy backoff, long deadlineNanos, CompletableFuture<Void> delivery) { }

    private byte[] serializeReport(TaskStatusReport report) {
        try {
            return TaskStatusWire.encode(report);
        } catch (IllegalArgumentException e) {
            LOG.warn("event=status_report_serialize_failed taskId={} error={}",
                    report.taskId(),
                    e.getMessage());
            return null;
        }
    }

    /** No status endpoint or delivery retries may substitute for an original journal operation. */
    public GenerationMultipartControl multipartControl(org.pangrova.protocol.v2.TaskRequest request) {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()
                || !request.getAttempt().hasWorkerExecutionIdentity()) {
            throw new IllegalStateException("Missing enrolled original multipart task transport");
        }
        return new RemoteGenerationMultipartControl(request.getAttempt(), bytes -> {
            long deadline = Math.min(request.getDeadlineEpochMs(),
                    System.currentTimeMillis() + TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis());
            return OriginalTaskControlExchange.exchange(file.client().httpClient(),
                    () -> !progressClosed && fileTransport == file,
                    (path, body) -> postRequest(file.origin() + path, body),
                    GenerationMultipartWire.PATH, bytes, GenerationMultipartWire.MAX_BYTES,
                    GenerationMultipartWire.MAX_BYTES, deadline);
        });
    }

    /** Original-publication traffic must use the explicitly installed private origin and its existing mTLS client. */
    public java.util.Optional<OrdinaryPublicationControl.Transport> ordinaryPublicationTransport() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new OrdinaryPublicationClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** Scalar proof uses only the already installed private mTLS process identity, never the status fallback. */
    public java.util.Optional<org.pangrova.worker.dataset.NativeScalarIndexControl.OriginalProof> scalarIndexProof() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of((command, deadline) -> {
            byte[] original = command.toByteArray();
            byte[] confirmed = OriginalTaskControlExchange.exchange(file.client().httpClient(),
                    () -> !progressClosed && fileTransport == file,
                    (path, body) -> postRequest(file.origin() + path, body), "/v1/task/scalar-index/proof",
                    original, org.pangrova.worker.dataset.NativeDatasetControlService.MAX_REQUEST_BYTES,
                    original.length, deadline);
            if (progressClosed || fileTransport != file
                    || !java.security.MessageDigest.isEqual(original, confirmed)) {
                throw new IllegalStateException("Original durable scalar proof did not confirm its exact command");
            }
        });
    }

    /** Official index proof uses the installed private mTLS process identity, never the status fallback. */
    public java.util.Optional<org.pangrova.worker.dataset.NativeOfficialIndexControl.OriginalProof>
            officialIndexProof() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of((command, deadline) -> {
            byte[] original = command.toByteArray();
            byte[] confirmed = OriginalTaskControlExchange.exchange(file.client().httpClient(),
                    () -> !progressClosed && fileTransport == file,
                    (path, body) -> postRequest(file.origin() + path, body), "/v1/task/official-index/proof",
                    original, org.pangrova.worker.dataset.NativeDatasetControlService.MAX_REQUEST_BYTES,
                    original.length, deadline);
            if (progressClosed || fileTransport != file
                    || !java.security.MessageDigest.isEqual(original, confirmed)) {
                throw new IllegalStateException(
                        "Original durable official index proof did not confirm its exact command");
            }
        });
    }

    /** The private proof is scoped to this original task and must complete before its own deadline. */
    public void requireExternalIcebergProof(org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
        var file = fileTransport;
        long remaining = seal.getDeadlineEpochMs() - System.currentTimeMillis();
        if (file == null || progressClosed || internalAuthSecret == null || internalAuthSecret.isBlank()
                || remaining <= 0 || seal.getSerializedSize() > IcebergMixedReadQualification.MAXIMUM_SEAL_BYTES
                || file.client().httpClient().followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalStateException("No live external Iceberg private proof transport");
        }
        var request = postRequest(file.origin() + IcebergMixedReadQualification.EXTERNAL_PROOF_PATH,
                HttpRequest.BodyPublishers.ofByteArray(seal.toByteArray()))
                .timeout(Duration.ofMillis(remaining)).build();
        var pending = file.client().httpClient().sendAsync(request, HttpResponse.BodyHandlers.discarding());
        try {
            var reply = pending.get(remaining, TimeUnit.MILLISECONDS);
            if (reply.statusCode() != java.net.HttpURLConnection.HTTP_NO_CONTENT
                    || !request.uri().equals(reply.uri()) || progressClosed || fileTransport != file
                    || System.currentTimeMillis() >= seal.getDeadlineEpochMs()) {
                throw new IllegalStateException("Original external Iceberg READ was not confirmed (HTTP "
                        + reply.statusCode() + ")");
            }
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted external Iceberg proof", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IllegalStateException("Unavailable external Iceberg proof", failure);
        }
    }

    /** The same registered transport, independent Iceberg original metadata port. */
    public java.util.Optional<org.pangrova.protocol.catalog.IcebergTaskReadAccess> icebergOriginalReadAccess() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new IcebergOriginalReadClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** Original immutable Dataset owner, independently correlated over the enrolled read-only task channel. */
    public java.util.Optional<org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification.OriginalReadOwner>
            realtimeHistoryReadOwner() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new RealtimeHistoryReadClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** The original retained Blob proof is available only on the enrolled private mTLS task channel. */
    public java.util.Optional<org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.HeldReadOwner>
            retainedBlobResultOwner() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new RetainedBlobResultProofClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** Original generated witness proof, on the existing enrolled read-only task transport. */
    public java.util.Optional<org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification.HeldReadOwner>
            generatedInputWitnessOwner() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new GeneratedInputWitnessProofClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** Separate read-only Paimon port on the established registered private task transport. */
    public java.util.Optional<org.pangrova.protocol.catalog.PaimonTaskReadAccess> paimonOriginalReadAccess() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(new PaimonOriginalReadClient(file.client().httpClient(),
                () -> !progressClosed && fileTransport == file,
                (path, body) -> postRequest(file.origin() + path, body)));
    }

    /** Independent event proof uses the same enrolled real Worker certificate, not the scalar authority. */
    public java.util.Optional<org.pangrova.worker.dataset.NativeRealtimeEventControl.OriginalProof>
            realtimeEventProof() {
        var file = fileTransport;
        if (progressClosed || file == null || internalAuthSecret == null || internalAuthSecret.isBlank()) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of((command, deadline) -> {
            boolean history = command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                    .RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE;
            byte[] original = history
                    ? org.pangrova.protocol.checksum.ProtocolChecksums.sha256(command.toByteString())
                            .getDigest().toByteArray()
                    : command.toByteArray();
            String endpoint = history ? "/v1/task/realtime-history/proof" : "/v1/task/realtime-event/proof";
            int limit = history ? 32 : org.pangrova.worker.dataset.NativeDatasetControlService.MAX_REQUEST_BYTES;
            byte[] confirmed = OriginalTaskControlExchange.exchange(file.client().httpClient(),
                    () -> !progressClosed && fileTransport == file,
                    (path, body) -> postRequest(file.origin() + path, body), endpoint,
                    original, limit, original.length, deadline);
            if (progressClosed || fileTransport != file
                    || !java.security.MessageDigest.isEqual(original, confirmed)) {
                throw new IllegalStateException("Original realtime event proof did not confirm its exact command");
            }
        });
    }

    /**
     * One synchronous metadata exchange on the original task transport, without progress/terminal retries.
     * The deployment must present its authenticated Worker peer identity; a shared service token is not one.
     */
    public TaskFileCustodyReply exchangeFile(TaskFileCustodyWire file, TaskFileCustodyRequest request,
            long deadlineEpochMs) {
        long remaining = Math.min(deadlineEpochMs - System.currentTimeMillis(),
                TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis());
        if (remaining <= 0) throw new IllegalStateException("Original file custody deadline expired");
        return sendFileReceipt(file::requireReply, request, remaining, false, false);
    }

    /** One bounded original provider ACK delivery, not a renewed task/START/readback deadline. */
    public TaskFileCustodyReply retainFileAcknowledgement(TaskFileCustodyWire file, TaskFileCustodyRequest request) {
        if (!request.hasAcknowledge() || fileTransport == null) {
            throw new IllegalArgumentException("Expected original acknowledgement on its installed task transport");
        }
        return sendFileReceipt(file::requireReply, request, TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis(),
                true, false);
    }

    /** Reuse only the explicitly enrolled original mTLS custody endpoint for event metadata operations. */
    public TaskFileCustodyReply exchangeEvent(org.pangrova.protocol.rest.task.RealtimeEventCustodyWire wire,
            TaskFileCustodyRequest request, long deadlineEpochMs) {
        boolean acknowledgement = request.hasAcknowledge();
        long remaining = acknowledgement ? TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis()
                : Math.min(deadlineEpochMs - System.currentTimeMillis(),
                        TerminalReportDeliveryPolicy.REQUEST_TIMEOUT.toMillis());
        if (remaining <= 0 || fileTransport == null
                || request.getRole() != TaskFileCustodyRequest.Role.EVENT_FRAGMENT) {
            throw new IllegalStateException("Original event custody transport or deadline unavailable");
        }
        return sendFileReceipt(wire::requireReply, request, remaining, acknowledgement, true);
    }

    private TaskFileCustodyReply sendFileReceipt(
            java.util.function.BiFunction<TaskFileCustodyRequest, TaskFileCustodyReply, TaskFileCustodyReply> validator,
            TaskFileCustodyRequest request, long remaining, boolean retainedAcknowledgement, boolean privateRequired) {
        var fileClient = fileTransport;
        String origin = fileClient != null ? fileClient.origin() : baseUrl;
        var transportClient = fileClient != null ? fileClient.client().httpClient() : httpClient;
        if (progressClosed || ((retainedAcknowledgement || privateRequired) && fileClient == null)
                || internalAuthSecret == null || !"https".equals(URI.create(origin).getScheme())
                || transportClient.followRedirects() != HttpClient.Redirect.NEVER
                || request.getSerializedSize() > TaskFileCustodyWire.MAX_BODY_BYTES) {
            throw new IllegalStateException("No qualified bounded task receipt transport");
        }
        var builder = postRequest(origin + "/v1/task/file-custody",
                HttpRequest.BodyPublishers.ofByteArray(request.toByteArray())).timeout(Duration.ofMillis(remaining));
        injectTraceContext(builder);
        var bytes = new java.io.ByteArrayOutputStream();
        var pending = transportClient.sendAsync(builder.build(), info -> {
            if (info.statusCode() != HTTP_OK) return HttpResponse.BodySubscribers.discarding();
            return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
                if (chunk.length > TaskFileCustodyWire.MAX_BODY_BYTES - bytes.size()) {
                    throw new IllegalStateException("Oversized file custody reply");
                }
                bytes.writeBytes(chunk);
            }));
        });
        try {
            var response = pending.get(remaining, TimeUnit.MILLISECONDS);
            if (response.statusCode() != HTTP_OK || response.headers().firstValue("Content-Type")
                    .filter(TaskStatusWire.MEDIA_TYPE::equalsIgnoreCase).isEmpty()) {
                throw new IllegalStateException("No original task file custody acknowledgement");
            }
            return validator.apply(request, TaskFileCustodyReply.parseFrom(bytes.toByteArray()));
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("File custody outcome unknown", interrupted);
        } catch (IOException | ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IllegalStateException("File custody outcome unknown", failure);
        }
    }

    /** One best-effort delivery after Meta acceptance. No retry or public HTTP route. */
    public void offerWorkerTelemetry(ReportWorkerSoftTelemetryRequest report) {
        var transport = fileTransport;
        if (transport == null || progressClosed || internalAuthSecret == null || internalAuthSecret.isBlank()
                || transport.client().httpClient().followRedirects() != HttpClient.Redirect.NEVER
                || report.getSerializedSize() > WorkerTelemetryWire.MAX_BYTES) return;
        var request = postRequest(transport.origin() + WorkerTelemetryWire.PATH,
                HttpRequest.BodyPublishers.ofByteArray(report.toByteArray()))
                .timeout(Duration.ofSeconds(1)).build();
        var call = transport.client().httpClient().sendAsync(request, HttpResponse.BodyHandlers.discarding());
        try {
            var reply = call.get(1, TimeUnit.SECONDS);
            if (reply.statusCode() != java.net.HttpURLConnection.HTTP_NO_CONTENT
                    || !request.uri().equals(reply.uri()) || progressClosed || fileTransport != transport) {
                throw new IllegalStateException("Direct Worker telemetry was not accepted");
            }
        } catch (InterruptedException interrupted) {
            call.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Worker telemetry delivery interrupted", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            call.cancel(true);
            throw new IllegalStateException("Worker telemetry delivery unavailable", failure);
        }
    }

    private HttpRequest.Builder postRequest(HttpRequest.BodyPublisher body) {
        return postRequest(baseUrl + "/v1/task/status-report", body);
    }

    private HttpRequest.Builder postRequest(String url, HttpRequest.BodyPublisher body) {
        HttpRequest.Builder builder =
                HttpRequest.newBuilder()
                        .uri(URI.create(url))
                        .header("Content-Type", TaskStatusWire.MEDIA_TYPE)
                        .header("Accept", TaskStatusWire.MEDIA_TYPE)
                        .header(ApiVersion.HEADER_NAME, String.valueOf(ApiVersion.CURRENT))
                        .POST(body);

        if (internalAuthSecret != null) {
            builder.header("Authorization", "Bearer " + internalAuthSecret);
        }

        return builder;
    }

    /** HTTP status code indicating the report was accepted. */
    private static final int HTTP_OK = 200;

    /** HTTP status code indicating the worker is not registered. */
    private static final int HTTP_CONFLICT = 409;

    /** Returns true if the response indicates the report was accepted. */
    private boolean handleResponseStatus(HttpResponse<byte[]> response, TaskStatusReport report) {
        int statusCode = response.statusCode();
        if (statusCode == HTTP_OK) {
            try {
                if (response.headers().firstValue("Content-Type")
                        .filter(TaskStatusWire.MEDIA_TYPE::equalsIgnoreCase).isEmpty()) {
                    return false;
                }
                var ack = TaskStatusAck.parseFrom(response.body());
                return ack.getUnknownFields().asMap().isEmpty()
                        && report.taskId().equals(ack.getTaskId()) && report.reportSequence() == ack.getSequence()
                        && (ack.getDirective() == TaskStatusAck.Directive.CONTINUE
                            || retiredResultNotice(ack.getDirective(), report));
            } catch (IOException malformed) {
                LOG.warn("event=status_report_ack_malformed taskId={}", report.taskId(), malformed);
                return false;
            }
        }
        if (statusCode == HTTP_CONFLICT) {
            LOG.warn("event=status_report_rejected reason=worker_not_registered "
                            + "taskId={} statusCode=409", report.taskId());
            return false;
        }
        LOG.warn("event=status_report_error taskId={} statusCode={}", report.taskId(), statusCode);
        return false;
    }

    private static boolean retiredResultNotice(TaskStatusAck.Directive directive, TaskStatusReport report) {
        if (directive != TaskStatusAck.Directive.RETIRED_RESULT_NOTICE
                || !"OUTPUT".equals(report.taskType()) || !"FINISHED".equals(report.state())
                || report.writeResult() != null || report.canonicalEvidence() == null) return false;
        var actual = report.canonicalStatus();
        return actual.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                && actual.getReportOrigin() == org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                && actual.getExecutionDrainState() == org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_UNSPECIFIED
                && !actual.hasError() && !actual.hasArtifactWork();
    }

    private void injectTraceContext(HttpRequest.Builder builder) {
        tracingProvider.inject(null, builder, HttpRequest.Builder::header);
    }

    private static String normalizeSecret(String secret) {
        return secret == null || secret.isBlank() ? null : secret;
    }

    static boolean isFinalState(String state) {
        return FINAL_STATE_FAILED.equals(state)
                || FINAL_STATE_FINISHED.equals(state)
                || FINAL_STATE_CANCELLED.equals(state);
    }


    private static LongCounter deliveryFailures(MetricsProvider metrics) {
        return checkNotNull(metrics, "metricsProvider must not be null").createCounter(
                "task_status_report_failed",
                "Number of final-state task status reports that failed after all retries",
                "reports");
    }

    /** Bounds live HTTP requests independently of the number of retained terminal owners. */
    static final class TerminalAttempts {
        static final int MAX_ACTIVE =
                org.pangrova.transport.http.client.HttpClientConfig.DEFAULT.maxConnections();
        @GuardedBy("this")
        private final LinkedHashSet<Runnable> waiting = new LinkedHashSet<>();
        @GuardedBy("this")
        private int active;

        void startOrQueue(Runnable attempt, CompletableFuture<Void> round) {
            boolean start;
            synchronized (this) {
                start = active < MAX_ACTIVE;
                if (start) {
                    active++;
                } else {
                    if (waiting.size() >= TerminalReportDeliveryPolicy.MAX_RETAINED_IDENTITIES) {
                        throw new RejectedExecutionException("Terminal report transport queue is full");
                    }
                    waiting.add(attempt);
                }
            }
            if (start) attempt.run();
            else round.whenComplete((ignored, failure) -> removeWaiting(attempt));
        }

        synchronized void removeWaiting(Runnable attempt) {
            waiting.remove(attempt);
        }

        void release() {
            Runnable next;
            synchronized (this) {
                if (waiting.isEmpty()) {
                    active--;
                    return;
                }
                var iterator = waiting.iterator();
                next = iterator.next();
                iterator.remove();
            }
            // A synchronously failed client request can release a slot on entry.
            // Schedule queued work rather than recursing through the queue.
            ForkJoinPool.commonPool().execute(next);
        }
    }
}
