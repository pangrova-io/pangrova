package org.pangrova.metastore.client;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.worker.WorkerInfo;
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
    private final int workerPort;
    private ProcessIncarnationStore.Identity identity;
    private Process child;

    LiveWorkerProcess() throws IOException {
        try (var coordinator = new ServerSocket(0, 1, InetAddress.getByName(HOST));
                var worker = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
            coordinatorPort = coordinator.getLocalPort();
            workerPort = worker.getLocalPort();
        }
    }

    int coordinatorPort() { return coordinatorPort; }
    String internalKey() { return internalKey; }

    AutoCloseable start(LiveQueryHostScenario.WorkerDeployment deployment) throws Exception {
        Path work = Files.createDirectory(deployment.directory().resolve("worker"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))).toRealPath();
        Path ledger = work.resolve("admission");
        Files.createDirectory(work.resolve("shuffle"));
        Path config = Files.createFile(work.resolve("worker.yml"),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        Files.writeString(config, JsonMapperFactory.shared().writeValueAsString(settings(deployment, work, ledger)));
        String cp = Files.readString(Path.of(System.getenv("META_WORKER_CLASSPATH_FILE"))).strip();
        assertTrue(!cp.isBlank());
        Path output = work.resolve("process.log");
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m", "-XX:MaxDirectMemorySize=512m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "-Djava.io.tmpdir=" + work,
                "-cp", cp, "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain", "--config", config.toString())
                .directory(work.toFile()).redirectErrorStream(true).redirectOutput(output.toFile());
        builder.environment().keySet().removeIf(key -> key.startsWith("PANGROVA_"));
        child = builder.start();
        boolean started = false;
        try {
            assertNotEquals(ProcessHandle.current().pid(), child.pid());
            identity = await().atMost(Duration.ofSeconds(30)).ignoreExceptionsInstanceOf(java.nio.file.NoSuchFileException.class).until(() -> {
                assertTrue(child.isAlive(), "Worker exited before enrollment");
                return ProcessIncarnationStore.readPublishedIdentity(ledger);
            }, java.util.Objects::nonNull);
            deployment.enroll().accept(WorkerProcessIdentity.newBuilder().setWorkerId(ID)
                    .setAdmissionDomainId(identity.ownershipDomainId()).setIncarnationId(identity.incarnationId()).build());
            Files.createFile(work.resolve(identity.ownershipDomainId() + "." + identity.incarnationId() + "."
                    + deployment.leafSha256() + ".ready"),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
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
        System.out.println("PASS Worker process, Native health and exact Rust Ready member pid=" + child.pid());
    }

    private Map<String, String> settings(LiveQueryHostScenario.WorkerDeployment deployment, Path work, Path ledger) {
        var root = deployment.root();
        var tls = deployment.worker();
        var hex = HexFormat.of();
        return Map.ofEntries(
                Map.entry("worker.id", ID), Map.entry("worker.host", HOST), Map.entry("worker.advertised-host", HOST),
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
