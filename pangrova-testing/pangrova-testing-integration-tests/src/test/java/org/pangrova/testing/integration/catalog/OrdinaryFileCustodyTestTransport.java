package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.observability.noop.NoOpMetricsProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.protocol.http.TaskStatusAck;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.tls.PemMutualTls;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Map;

/** The actual task HTTP client and custody handler on an isolated mutually authenticated channel. */
final class OrdinaryFileCustodyTestTransport implements AutoCloseable {
    private final RemoteTaskStatusReporter worker;
    private final HttpsServer server;
    private final java.util.Optional<FilesForPeer> processFiles;

    private record FilesForPeer(TestTlsAuthority.Identity client, java.nio.file.Path ca) {}

    private record Identities(javax.net.ssl.SSLContext coordinator, javax.net.ssl.SSLContext worker,
            java.security.cert.Certificate certificate, java.util.Optional<FilesForPeer> processFiles) {
        static Identities issue(TestTlsAuthority ca) throws Exception {
            var coordinator = ca.issue("custody-coordinator", "localhost", false);
            var worker = ca.issue("custody-worker", "localhost", false);
            try (var input = Files.newInputStream(worker.certificateChain())) {
                return new Identities(PemMutualTls.context(coordinator.certificateChain(), coordinator.privateKey(), ca.root()),
                        PemMutualTls.context(worker.certificateChain(), worker.privateKey(), ca.root()),
                        CertificateFactory.getInstance("X.509").generateCertificate(input),
                        java.util.Optional.of(new FilesForPeer(worker, ca.root())));
            }
        }
    }
    private final String origin;
    private final java.util.concurrent.atomic.AtomicBoolean loseReply = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean loseRequest = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.List<String> multipartCalls = new java.util.concurrent.CopyOnWriteArrayList<>();

    void loseNextMultipartRequest() {
        loseRequest.set(true);
    }

    void loseNextMultipartReply() {
        loseReply.set(true);
    }

    java.util.List<String> multipartCalls() {
        return java.util.List.copyOf(multipartCalls);
    }

    OrdinaryFileCustodyTestTransport(TestTlsAuthority ca, WorkerRegistry registry,
            WorkerRegistrationIdentity assignment, OrdinaryFileCustodyExchange exchange) throws Exception {
        this(ca, registry, assignment, exchange, java.util.Optional.empty());
    }

    OrdinaryFileCustodyTestTransport(TestTlsAuthority ca, WorkerRegistry registry,
            WorkerRegistrationIdentity assignment, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads)
            throws Exception {
        this(ca, registry, assignment, exchange, paimonReads, java.util.Optional.empty());
    }

    OrdinaryFileCustodyTestTransport(TestTlsAuthority ca, WorkerRegistry registry,
            WorkerRegistrationIdentity assignment, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads)
            throws Exception {
        this(ca, registry, assignment, exchange, paimonReads, icebergReads, java.util.Optional.empty());
    }

    OrdinaryFileCustodyTestTransport(TestTlsAuthority ca, WorkerRegistry registry,
            WorkerRegistrationIdentity assignment, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
            java.util.Optional<org.pangrova.coordinator.generation.GenerationMultipartEndpoint> multipart)
            throws Exception {
        this(Identities.issue(ca), registry, assignment, exchange, paimonReads, icebergReads, multipart);
    }

    OrdinaryFileCustodyTestTransport(
            org.pangrova.server.coordinator.bootstrap.MetaDatasetExportFixture.Multipart fixture,
            OrdinaryFileCustodyExchange exchange, org.pangrova.coordinator.generation.GenerationMultipartEndpoint multipart)
            throws Exception {
        this(new Identities(fixture.coordinatorTls(), fixture.workerTls(), fixture.workerCertificate(),
                        java.util.Optional.empty()),
                fixture.registry(), fixture.worker(), exchange, java.util.Optional.empty(), java.util.Optional.empty(),
                java.util.Optional.of(multipart));
    }

    private OrdinaryFileCustodyTestTransport(Identities identities, WorkerRegistry registry,
            WorkerRegistrationIdentity assignment, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
            java.util.Optional<org.pangrova.coordinator.generation.GenerationMultipartEndpoint> multipart)
            throws Exception {
        processFiles = identities.processFiles();
        var coordinatorTls = identities.coordinator();
        var workerTls = identities.worker();
        var expected = identities.certificate();
        var receiver = CoordinatorTaskResource.FileCustody.registered(
                Map.of(Sha256Digests.sha256Hex(expected.getEncoded()), assignment), registry,
                Duration.ofMinutes(5), exchange, paimonReads, icebergReads, multipart);
        server = HttpsServer.create(new InetSocketAddress("localhost", 0), 8);
        server.setHttpsConfigurator(new HttpsConfigurator(coordinatorTls) {
            @Override public void configure(HttpsParameters parameters) {
                var tls = getSSLContext().getDefaultSSLParameters();
                tls.setNeedClientAuth(true);
                parameters.setSSLParameters(tls);
            }
        });
        server.createContext("/v1/task/status-report", message ->
                acknowledgeReport((HttpsExchange) message, expected, assignment));
        server.createContext("/v1/task/file-custody", message -> {
            try (message) {
                var tls = ((HttpsExchange) message).getSSLSession();
                var cert = (X509Certificate) tls.getPeerCertificates()[0];
                if (!"POST".equals(message.getRequestMethod()) || !"Bearer fixture-task-service".equals(
                        message.getRequestHeaders().getFirst("Authorization"))) {
                    message.sendResponseHeaders(403, -1);
                    return;
                }
                var response = receiver.receive(cert, message.getRequestBody()).toByteArray();
                message.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                message.sendResponseHeaders(200, response.length);
                message.getResponseBody().write(response);
            }
        });
        server.createContext("/v1/task/ordinary-publication/proof", message ->
                publication(message, receiver::reopenPublication));
        server.createContext("/v1/task/ordinary-publication/complete", message ->
                publication(message, receiver::completePublication));
        server.createContext("/v1/task/scalar-index/proof", message -> publication(message,
                (peer, body) -> org.pangrova.protocol.v2.RuntimeCommand.parseFrom(
                        receiver.proveScalarIndex(peer, body))));
        server.createContext("/v1/task/official-index/proof", message -> publication(message,
                (peer, body) -> org.pangrova.protocol.v2.RuntimeCommand.parseFrom(
                        receiver.proveOfficialIndex(peer, body))));
        if (paimonReads.isPresent()) {
            server.createContext("/v1/task/paimon-original-read", message ->
                    publication(message, receiver::readPaimon));
        }
        if (multipart.isPresent()) {
            server.createContext(org.pangrova.protocol.rest.task.GenerationMultipartWire.PATH, message ->
                    publication(message, (peer, body) -> {
                        byte[] bytes = body.readNBytes(org.pangrova.protocol.rest.task.GenerationMultipartWire.MAX_BYTES + 1);
                        var request = org.pangrova.protocol.rest.task.GenerationMultipartWire.parseCall(bytes);
                        multipartCalls.add(request.getOperationCase().name());
                        if (loseRequest.getAndSet(false)) {
                            return org.pangrova.protocol.http.GenerationMultipartReply.getDefaultInstance();
                        }
                        byte[] reply = receiver.generationMultipart(peer, new java.io.ByteArrayInputStream(bytes));
                        if (loseReply.getAndSet(false)) {
                            return org.pangrova.protocol.http.GenerationMultipartReply.getDefaultInstance();
                        }
                        return org.pangrova.protocol.http.GenerationMultipartReply.parseFrom(reply);
                    }));
        }
        if (icebergReads.isPresent()) {
            server.createContext("/v1/task/iceberg-original-read", message ->
                    publication(message, receiver::readIceberg));
        }
        origin = "https://localhost:" + server.getAddress().getPort();
        worker = new RemoteTaskStatusReporter(origin, new NoOpTracingProvider(), new NoOpMetricsProvider(),
                "fixture-task-service", workerTls);
        worker.installFileTransport(origin, workerTls);
        server.start();
    }

    @FunctionalInterface
    private interface PublicationCall {
        com.google.protobuf.Message call(X509Certificate peer, java.io.InputStream body) throws java.io.IOException;
    }

    private static void publication(com.sun.net.httpserver.HttpExchange message, PublicationCall call)
            throws java.io.IOException {
        try (message) {
            var tls = ((HttpsExchange) message).getSSLSession();
            var cert = (X509Certificate) tls.getPeerCertificates()[0];
            if (!"POST".equals(message.getRequestMethod()) || !"Bearer fixture-task-service".equals(
                    message.getRequestHeaders().getFirst("Authorization"))) {
                message.sendResponseHeaders(403, -1);
                return;
            }
            byte[] response = call.call(cert, message.getRequestBody()).toByteArray();
            message.getResponseHeaders().set("Content-Type", "application/x-protobuf");
            message.sendResponseHeaders(200, response.length);
            message.getResponseBody().write(response);
        }
    }

    /** The same mTLS endpoint owns delivery acknowledgements for the enrolled process's selected reads. */
    private static void acknowledgeReport(HttpsExchange message, java.security.cert.Certificate expected,
            WorkerRegistrationIdentity worker) throws java.io.IOException {
        try (message) {
            if (!"POST".equals(message.getRequestMethod())
                    || !expected.equals(message.getSSLSession().getPeerCertificates()[0])
                    || !"Bearer fixture-task-service".equals(message.getRequestHeaders().getFirst("Authorization"))
                    || !TaskStatusWire.MEDIA_TYPE.equals(message.getRequestHeaders().getFirst("Content-Type"))) {
                message.sendResponseHeaders(403, -1);
                return;
            }
            var body = message.getRequestBody().readNBytes(TaskStatusReport.MAX_HTTP_BODY_BYTES + 1);
            var report = TaskStatusWire.decode(body);
            var process = report.reportedAttempt().getWorkerExecutionIdentity();
            if (!worker.workerId().equals(report.workerId())
                    || !worker.admissionDomainId().equals(process.getAdmissionDomainId())
                    || !worker.incarnationId().equals(process.getIncarnationId())) {
                message.sendResponseHeaders(409, -1);
                return;
            }
            var ack = TaskStatusAck.newBuilder().setTaskId(report.taskId()).setSequence(report.reportSequence())
                    .setDirective(TaskStatusAck.Directive.CONTINUE).build().toByteArray();
            message.getResponseHeaders().set("Content-Type", TaskStatusWire.MEDIA_TYPE);
            message.sendResponseHeaders(200, ack.length);
            message.getResponseBody().write(ack);
        }
    }

    /** The independent actual Worker process receives only the existing isolated fixture's enrolled TLS files. */
    void writePeerConfig(java.nio.file.Path destination) throws java.io.IOException {
        var files = processFiles.orElseThrow(() ->
                new IllegalStateException("In-process credentials cannot be exported"));
        var properties = new java.util.Properties();
        properties.setProperty("origin", origin);
        properties.setProperty("certificate", files.client().certificateChain().toString());
        properties.setProperty("key", files.client().privateKey().toString());
        properties.setProperty("trust", files.ca().toString());
        try (var out = Files.newOutputStream(destination)) {
            properties.store(out, null);
        }
    }

    RemoteTaskStatusReporter reporter() { return worker; }

    org.pangrova.worker.jni.NativeOrdinaryFileCallbacks callbacks(
            org.pangrova.protocol.v2.TaskRequest original, com.google.protobuf.ByteString scope) {
        return new org.pangrova.worker.jni.NativeOrdinaryFileCallbacks(
                new org.pangrova.protocol.rest.task.ValidatedTaskSubmission(
                        org.pangrova.protocol.rest.task.SubmitTaskRequest.from(original)), scope, worker.ordinaryFileTransport());
    }

    org.pangrova.worker.dataset.OrdinaryPublicationControl.Confirmed reopenPublication(
            org.pangrova.protocol.v2.PrepareDistributedWriteRequest dispatched) {
        return worker.ordinaryPublicationTransport().orElseThrow().reopen(dispatched);
    }

    @Override
    public void close() {
        worker.close();
        server.stop(0);
    }
}
