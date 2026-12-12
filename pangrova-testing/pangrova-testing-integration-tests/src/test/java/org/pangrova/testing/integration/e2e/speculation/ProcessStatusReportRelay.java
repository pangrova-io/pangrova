package org.pangrova.testing.integration.e2e.speculation;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;

/** Observes real processes; optional HTTP endpoint translation routes control traffic through a proxy. */
@ThreadSafe
final class ProcessStatusReportRelay implements AutoCloseable {
    private static final Set<String> HOP_HEADERS = Set.of("connection", "content-length", "expect", "host",
            "upgrade", "transfer-encoding", "http2-settings", "te", "trailer", "keep-alive");
    private final HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(5)).build();
    private final ExecutorService threads = ManagedExecutorFactory.newFixedThreadPool("process-report-relay", 8);
    private final HttpServer server;
    private com.sun.net.httpserver.HttpsServer workerTls;
    private final CopyOnWriteArrayList<Delivery> deliveries = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Registration> registrations = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Heartbeat> heartbeats = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Throwable> forwardingFailures = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<ReportHold> holds = new CopyOnWriteArrayList<>();
    private volatile ToIntFunction<WorkerRegistrationRequest> httpPortMapping = WorkerRegistrationRequest::httpPort;
    private final ReentrantReadWriteLock membershipRouting = new ReentrantReadWriteLock(true);
    private boolean membershipUnavailable;
    private volatile URI coordinator;
    private volatile boolean closed;

    ProcessStatusReportRelay() throws IOException {
        server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 8);
        server.createContext("/", this::forward);
        server.setExecutor(threads);
        server.start();
    }

    int port() { return server.getAddress().getPort(); }

    /** Enables the authenticated Worker control path before any Stage Worker starts. */
    void enableWorkerTls(javax.net.ssl.SSLContext tls) throws IOException {
        if (coordinator != null || workerTls != null) throw new IllegalStateException("Relay is already configured");
        workerTls = com.sun.net.httpserver.HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 8);
        workerTls.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(tls));
        workerTls.createContext("/", this::forward);
        workerTls.setExecutor(threads);
        workerTls.start();
    }

    String workerUrl() {
        return workerTls == null ? "http://127.0.0.1:" + port()
                : "https://127.0.0.1:" + workerTls.getAddress().getPort();
    }

    void connect(URI actualCoordinator) {
        if (coordinator != null) throw new IllegalStateException("Coordinator endpoint is already bound");
        coordinator = Objects.requireNonNull(actualCoordinator);
    }

    void reconnect(URI actualCoordinator) {
        if (coordinator == null) throw new IllegalStateException("Coordinator endpoint is not bound");
        coordinator = Objects.requireNonNull(actualCoordinator);
    }

    /** Drain in-flight membership forwards before intentionally stopping the upstream for roster installation. */
    void setMembershipUnavailable(boolean unavailable) {
        var lock = membershipRouting.writeLock();
        lock.lock();
        try {
            membershipUnavailable = unavailable;
        } finally {
            lock.unlock();
        }
    }

    void mapWorkerHttpPorts(ToIntFunction<WorkerRegistrationRequest> mapping) {
        if (!registrations.isEmpty()) throw new IllegalStateException("Workers are already registered");
        httpPortMapping = Objects.requireNonNull(mapping);
    }

    ReportHold holdReports(Predicate<TaskStatusReport> select) {
        ReportHold retained = new ReportHold(Objects.requireNonNull(select), new CompletableFuture<>());
        holds.add(retained);
        return retained;
    }

    void releaseReports() {
        holds.forEach(ReportHold::close);
        holds.clear();
    }

    List<Delivery> deliveries() { return List.copyOf(deliveries); }
    List<Registration> registrations() { return List.copyOf(registrations); }
    List<Heartbeat> heartbeats() { return List.copyOf(heartbeats); }
    List<Throwable> forwardingFailures() { return List.copyOf(forwardingFailures); }

    private void forward(HttpExchange exchange) throws IOException {
        try (exchange) {
            byte[] body = exchange.getRequestBody().readAllBytes();
            Delivery delivery = observe(exchange, body);
            Registration registration = observeRegistration(exchange, body);
            Heartbeat heartbeat = observeHeartbeat(exchange, body);
            delaySelected(delivery);
            HttpResponse<byte[]> response;
            if (registration != null || heartbeat != null) {
                var lock = membershipRouting.readLock();
                lock.lock();
                try {
                    if (membershipUnavailable) {
                        exchange.sendResponseHeaders(503, -1);
                        return;
                    }
                    response = send(exchange, registration == null ? body : mappedRegistration(registration));
                } finally {
                    lock.unlock();
                }
            } else {
                response = send(exchange, body);
            }
            if (delivery != null) delivery.response().set(response);
            if (registration != null) registration.response().set(response);
            if (heartbeat != null) heartbeat.response().set(response);
            response.headers().map().forEach((name, values) -> {
                if (!HOP_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                    exchange.getResponseHeaders().put(name, values);
                }
            });
            exchange.sendResponseHeaders(response.statusCode(), response.body().length == 0 ? -1 : response.body().length);
            if (response.body().length != 0) exchange.getResponseBody().write(response.body());
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            forwardingFailures.add(failure);
            throw new IOException("Actual process report forwarding interrupted", failure);
        } catch (IOException | RuntimeException failure) {
            forwardingFailures.add(failure);
            throw failure;
        }
    }

    private byte[] mappedRegistration(Registration registration) throws IOException {
        var actual = registration.request();
        int port = httpPortMapping.applyAsInt(actual);
        if (port == actual.httpPort()) return registration.body();
        // Only network routing changes. Identity, capabilities, Native endpoints and all task
        // reports remain the exact production values; keep the original registration for evidence.
        var forwarded = new WorkerRegistrationRequest(actual.workerId(), actual.httpHost(), port,
                actual.transportPort(), actual.resultServerPort(), actual.protocolVersion(),
                actual.rackId(), actual.dataLocality(), actual.shuffleMode(),
                actual.capabilityInventory(), actual.copyTaskTlsPort(), actual.workerExecutionIdentity(),
                actual.shuffleProvider(), actual.cdcIngestSupported());
        return JsonMapperFactory.shared().writeValueAsBytes(forwarded);
    }

    private Delivery observe(HttpExchange exchange, byte[] body) throws IOException {
        if (!exchange.getRequestURI().getPath().equals("/v1/task/status-report")) return null;
        var report = TaskStatusWire.decode(body);
        var delivery = new Delivery(report, body.clone(), System.nanoTime(), new AtomicReference<>());
        deliveries.add(delivery);
        return delivery;
    }

    private Registration observeRegistration(HttpExchange exchange, byte[] body) {
        if (!exchange.getRequestURI().getPath().equals("/v1/workers/register")) return null;
        var registration = new Registration(body.clone(), System.nanoTime(), new AtomicReference<>());
        registrations.add(registration);
        return registration;
    }

    private Heartbeat observeHeartbeat(HttpExchange exchange, byte[] body) throws IOException {
        if (!exchange.getRequestURI().getPath().equals("/v1/worker/heartbeat")) return null;
        var heartbeat = new Heartbeat(JsonMapperFactory.shared().readValue(body, HeartbeatRequest.class),
                System.nanoTime(), new AtomicReference<>());
        heartbeats.add(heartbeat);
        return heartbeat;
    }

    private void delaySelected(Delivery delivery) throws InterruptedException {
        if (delivery == null) return;
        for (ReportHold retained : holds) {
            if (!retained.select().test(delivery.report())) continue;
            try {
                retained.released().get();
            } catch (java.util.concurrent.ExecutionException failure) {
                throw new IllegalStateException("Report hold failed", failure.getCause());
            }
        }
    }

    private HttpResponse<byte[]> send(HttpExchange exchange, byte[] body) throws IOException, InterruptedException {
        URI target = Objects.requireNonNull(coordinator, "Actual Coordinator endpoint is not connected");
        var request = HttpRequest.newBuilder(target.resolve(exchange.getRequestURI()))
                .timeout(Duration.ofSeconds(30));
        exchange.getRequestHeaders().forEach((name, values) -> {
            if (!HOP_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                values.forEach(value -> request.header(name, value));
            }
        });
        return client.send(request.method(exchange.getRequestMethod(),
                body.length == 0 ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body))
                .build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    @Override
    public void close() throws InterruptedException {
        if (closed) return;
        releaseReports();
        if (workerTls != null) workerTls.stop(0);
        server.stop(0);
        threads.shutdown();
        try {
            if (!threads.awaitTermination(40, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Actual process report forwarding has not exited");
            }
            closed = true;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw failure;
        }
    }

    record Delivery(TaskStatusReport report, byte[] body, long receivedNanos,
            AtomicReference<HttpResponse<byte[]>> response) {
        @Override public byte[] body() { return body.clone(); }
    }

    record Registration(byte[] body, long receivedNanos,
            AtomicReference<HttpResponse<byte[]>> response) {
        @Override public byte[] body() { return body.clone(); }
        WorkerRegistrationRequest request() {
            try {
                return JsonMapperFactory.shared().readValue(body, WorkerRegistrationRequest.class);
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException("Malformed observed Worker registration", failure);
            }
        }
    }

    record Heartbeat(HeartbeatRequest request, long receivedNanos,
                     AtomicReference<HttpResponse<byte[]>> response) { }

    record ReportHold(Predicate<TaskStatusReport> select, CompletableFuture<Void> released) implements AutoCloseable {
        @Override public void close() { released.complete(null); }
    }
}
