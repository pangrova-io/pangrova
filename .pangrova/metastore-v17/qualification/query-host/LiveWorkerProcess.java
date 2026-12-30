package org.pangrova.metastore.client;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.GetWorkerRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerProcessIdentity;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Starts the standard Worker process with an independent classpath and its own durable admission ledger. */
final class LiveWorkerProcess {
    private static final String HOST = "127.0.0.1";
    private static final String ID = "worker-alpha";
    private final String internalKey = UUID.randomUUID().toString();
    private final int coordinatorPort;
    private final boolean qualityWorker;
    private final int workerPort;
    private ProcessIncarnationStore.Identity identity;
    private Process child;
    private LiveQueryHostScenario.WorkerDeployment original;

    private final Map<String, String> workerOptions;

    LiveWorkerProcess(boolean qualityWorker, Map<String, String> workerOptions) throws IOException {
        this.workerOptions = Map.copyOf(workerOptions);
        this.qualityWorker = qualityWorker;
        try (var coordinator = new ServerSocket(0, 1, InetAddress.getByName(HOST));
                var worker = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
            coordinatorPort = coordinator.getLocalPort();
            workerPort = worker.getLocalPort();
        }
    }

    int coordinatorPort() { return coordinatorPort; }
    String internalKey() { return internalKey; }

    AutoCloseable start(LiveQueryHostScenario.WorkerDeployment deployment) throws Exception {
        original = deployment;
        Path work = Files.createDirectory(deployment.directory().resolve("worker"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))).toRealPath();
        Path ledger = work.resolve("admission");
        Files.createDirectory(work.resolve("shuffle"));
        Path config = Files.createFile(work.resolve("worker.yml"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        var configuration = new java.util.LinkedHashMap<>(
                settings(deployment, work, ledger, ID, internalKey, workerPort, coordinatorPort));
        configuration.putAll(workerOptions);
        Files.writeString(config, JsonMapperFactory.shared().writeValueAsString(configuration));
        String cp = Files.readString(Path.of(System.getenv("META_WORKER_CLASSPATH_FILE"))).strip();
        assertTrue(!cp.isBlank());
        Path output = work.resolve("process.log");
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                workerOptions.containsKey("worker.cdc.kafka.bootstrap-servers") ? "-Xmx1024m" : "-Xmx512m",
                "-XX:MaxDirectMemorySize=512m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "-Djava.io.tmpdir=" + work,
                "-cp", cp, "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain", "--config", config.toString())
                .directory(work.toFile()).redirectErrorStream(true).redirectOutput(output.toFile());
        var warehouse = java.util.Set.of("PANGROVA_QUALITY_ACCESS", "PANGROVA_QUALITY_SECRET");
        builder.environment().keySet().removeIf(key -> key.startsWith("PANGROVA_")
                && !(qualityWorker && warehouse.contains(key)));
        child = builder.start();
        boolean started = false;
        try {
            assertNotEquals(ProcessHandle.current().pid(), child.pid());
            identity = await().atMost(Duration.ofSeconds(30)).ignoreExceptionsInstanceOf(java.nio.file.NoSuchFileException.class).until(() -> {
                assertTrue(child.isAlive(), "Worker exited before enrollment");
                return ProcessIncarnationStore.readPublishedIdentity(ledger);
            }, java.util.Objects::nonNull);
            enroll(deployment, ID, work, identity);
            var health = HttpRequest.newBuilder(URI.create("http://" + HOST + ":" + workerPort + "/v1/health"))
                    .timeout(Duration.ofSeconds(3)).build();
            var http = HttpClient.newHttpClient();
            await().atMost(Duration.ofSeconds(60)).ignoreExceptionsInstanceOf(IOException.class).until(() -> {
                assertTrue(child.isAlive(), "Worker exited before Native readiness");
                return http.send(health, HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
            });
            Files.delete(config);
            started = true;
            return () -> {
                assertTrue(child.isAlive(), "Worker exited before the drain");
                stop();
                try {
                    verifyExit(output, child.exitValue());
                } finally {
                    Files.copy(output, System.err);
                }
                var next = ProcessIncarnationStore.open(ledger);
                try {
                    assertTrue(next.isRetired(identity), "Worker did not retire the exact admission identity");
                } finally {
                    next.closeAfterDrain(() -> {});
                }
                System.out.println("PASS Worker process drained and released its exact durable admission identity");
            };
        } finally {
            if (!started) {
                stop();
                Files.copy(output, System.err);
            }
        }
    }

    static void verifyExit(Path output, int status) throws IOException {
        // Process.destroy sends SIGTERM on the supported Unix hosts.
        assertTrue(status == 0 || status == 143, "Unexpected Worker exit " + status);
        var expected = java.util.List.of("event=meta_membership_unregistered workerId=" + ID,
                "event=native_runtime_shutdown", "event=worker_shutdown_completed workerId=" + ID);
        int observed = 0;
        try (var lines = Files.newBufferedReader(output)) {
            for (String line; (line = lines.readLine()) != null;) {
                assertTrue(!line.contains("Exception in thread") && !line.contains("A fatal error has been detected"),
                        "Worker process reported a fatal error");
                if (observed < expected.size() && line.contains(expected.get(observed))) observed++;
            }
        }
        assertEquals(expected.size(), observed, "Incomplete Worker retirement and Native shutdown");
    }

    private void stop() throws InterruptedException {
        if (!child.isAlive()) return;
        child.destroy();
        if (!child.waitFor(60, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "Worker did not terminate");
            throw new AssertionError("Worker did not complete graceful shutdown");
        }
    }

    void verify(WorkerInfo member) {
        assertTrue(child.isAlive());
        assertEquals(ID, member.workerId());
        assertEquals(HOST, member.host());
        assertEquals(workerPort, member.httpPort());
        assertTrue(member.transportPort() > 0);
        assertEquals(identity.ownershipDomainId(), member.workerExecutionIdentity().admissionDomainId());
        assertEquals(identity.incarnationId(), member.workerExecutionIdentity().incarnationId());
        // Observe a complete hard renewal before exercising the single admission. A rejected read
        // stops the run. Never retry SQL or submit while an authority operation is unresolved.
        try (var observer = new MetaClient(original.worker())) {
            var before = readLease(observer);
            var after = await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(250))
                    .until(() -> readLease(observer), lease -> Long.compareUnsigned(
                            lease.getRevision(), before.getRevision()) > 0);
            assertEquals(before.getFence(), after.getFence());
            assertEquals(before.getRegistrationRevision(), after.getRegistrationRevision());
            assertEquals(before.getRegistrationRecordSha256(), after.getRegistrationRecordSha256());
            var expiry = MetaWireCodec.decodeInstant(after.getCommittedExpiresAt());
            assertTrue(expiry.isAfter(MetaWireCodec.decodeInstant(before.getCommittedExpiresAt())));
            System.out.println("Worker original revision=" + before.getRevision() + " renewed="
                    + after.getRevision() + " expires=" + expiry);
        }
        System.out.println("PASS Worker process, Native health and exact Rust Ready member pid=" + child.pid());
    }

    private WorkerLease readLease(MetaClient observer) {
        assertTrue(child.isAlive());
        var route = original.registry();
        var reply = observer.getWorker(route, GetWorkerRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setWorkerId(ID).setAbsoluteDeadline(MetaWireCodec.encodeInstant(
                        MetaCallDeadline.absoluteAfter(Duration.ofSeconds(3)))).build());
        assertTrue(reply.hasObservation() && reply.getObservation().hasMember(), "Missing original Worker");
        var member = reply.getObservation().getMember();
        assertTrue(!member.getTransportFenced());
        var lease = member.getLease();
        assertEquals(WorkerLifecycle.WORKER_READY, lease.getLifecycle());
        assertEquals(ID, lease.getFence().getIdentity().getWorkerId());
        assertEquals(identity.ownershipDomainId(), lease.getFence().getIdentity().getAdmissionDomainId());
        assertEquals(identity.incarnationId(), lease.getFence().getIdentity().getIncarnationId());
        return lease;
    }

    static void enroll(LiveQueryHostScenario.WorkerDeployment deployment, String workerId, Path work,
            ProcessIncarnationStore.Identity identity) throws IOException {
        deployment.enroll().accept(WorkerProcessIdentity.newBuilder().setWorkerId(workerId)
                .setAdmissionDomainId(identity.ownershipDomainId()).setIncarnationId(identity.incarnationId()).build());
        Files.createFile(work.resolve(identity.ownershipDomainId() + "." + identity.incarnationId() + "."
                + deployment.leafSha256() + ".ready"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
    }

    static Map<String, String> settings(LiveQueryHostScenario.WorkerDeployment deployment, Path work,
            Path ledger, String workerId, String internalKey, int workerPort, int coordinatorPort) {
        var root = deployment.root();
        var tls = deployment.worker();
        var hex = HexFormat.of();
        return Map.ofEntries(
                Map.entry("worker.id", workerId), Map.entry("worker.host", HOST), Map.entry("worker.advertised-host", HOST),
                Map.entry("worker.port", Integer.toString(workerPort)), Map.entry("worker.transport.port", "0"),
                Map.entry("worker.coordinator-url", "http://" + HOST + ":" + coordinatorPort),
                Map.entry("worker.internal-auth-secret", internalKey),
                Map.entry("worker.admission.state-directory", ledger.toString()),
                Map.entry("worker.spill.directory", work.resolve("spill").toString()),
                Map.entry("worker.shuffle.mode", "NATIVE"),
                Map.entry("worker.shuffle.service.spill-directory", work.resolve("shuffle").toString()),
                Map.entry("meta.client.host", tls.hostname()),
                Map.entry("meta.client.tls-server-name", tls.tlsServerName()),
                Map.entry("meta.client.port", String.valueOf(tls.port())),
                Map.entry("meta.client.cluster-incarnation", hex.formatHex(root.clusterIncarnation())),
                Map.entry("meta.client.group-id", hex.formatHex(root.groupId())),
                Map.entry("meta.client.scope-id", hex.formatHex(root.scopeId())),
                Map.entry("meta.client.owner-epoch", Long.toString(root.ownerEpoch())),
                Map.entry("meta.client.directory-revision", Long.toString(root.directoryRevision())),
                Map.entry("meta.client.authority-epoch", Long.toString(root.authorityEpoch())),
                Map.entry("meta.client.root-ca", tls.rootCa().toString()),
                Map.entry("meta.client.peer-certificate-sha256", tls.peerCertificateSha256()),
                Map.entry("meta.client.worker.certificate-chain", tls.certificateChain().toString()),
                Map.entry("meta.client.worker.private-key", tls.privateKey().toString()),
                Map.entry("meta.client.worker.enrollment-ready-directory", work.toString()));
    }
}
